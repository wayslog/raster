//! Quiescent and concurrent non-blocking checkpoints of the hot log, cold data log, and cold index.

use super::{Address, F2Kv, F2KvCore, Guid, Key, Session, Status, Value};
use crate::core::auto_compact::AutoCompactionConfig;
use crate::core::checkpoint::{
    CheckpointDirs, Decoder, Encoder, IndexMetadata, LogMetadata, write_durable,
};
use crate::core::cold_store::ColdStore;
use crate::core::cpr::LogCallback;
use crate::core::device::{
    DEFAULT_MAX_OPEN_SEGMENTS, DEFAULT_MAX_PENDING_IOS, DeviceOptions, IoBackend,
    validate_device_params,
};
use crate::core::hlog::{HybridLog, LogConfig};
use crate::core::{FasterKv, ReadCacheConfig, StoreConfig};
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU8, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

const MAGIC: u64 = 0x5241_5354_4552_4632; // "RASTERF2"
const FORMAT: u64 = 2;
/// Default maximum number of session serials retained per F2 checkpoint epoch.
pub const DEFAULT_MAX_COMPLETED_SESSIONS: usize = 1024;
/// Internal alias preserved for existing tests.
#[cfg(test)]
pub(crate) const MAX_COMPLETED_SESSIONS: usize = DEFAULT_MAX_COMPLETED_SESSIONS;
/// Default lazy compaction wait window between hot and cold checkpoints
/// (matching C++ FASTER's `kLazyCompactionMaxWait`).
pub const DEFAULT_LAZY_COMPACTION_WAIT: Duration = Duration::from_secs(2);

/// Global phase of an F2 joint checkpoint or recovery lifecycle.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum F2CheckpointPhase {
    Rest = 0,
    HotStoreCheckpoint = 1,
    ColdStoreCheckpoint = 2,
    Recover = 3,
}

impl F2CheckpointPhase {
    #[inline(always)]
    fn from_u8(raw: u8) -> Self {
        match raw {
            0 => Self::Rest,
            1 => Self::HotStoreCheckpoint,
            2 => Self::ColdStoreCheckpoint,
            _ => Self::Recover,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum StoreCheckpointStatus {
    Idle,
    Requested,
    Active,
    Finished,
    Failed,
}

#[derive(Default)]
struct LazyWaitState {
    compaction_completed: bool,
    skip_wait: bool,
    abort_wait: bool,
}

struct CheckpointRuntime {
    joint_token: Guid,
    callback: Option<LogCallback>,
    hot_driver_guid: Option<Guid>,
    hot_checkpoint_ceiling: Option<Address>,
    cold_status: StoreCheckpointStatus,
    joint_result: Status,
    last_result: Status,
    pending_callbacks: HashMap<Guid, u64>,
    abandoned_guids: HashSet<Guid>,
    callbacks_remaining: usize,
    started_at: Option<Instant>,
}

impl Default for CheckpointRuntime {
    fn default() -> Self {
        Self {
            joint_token: Guid(0),
            callback: None,
            hot_driver_guid: None,
            hot_checkpoint_ceiling: None,
            cold_status: StoreCheckpointStatus::Idle,
            joint_result: Status::Ok,
            last_result: Status::Ok,
            pending_callbacks: HashMap::new(),
            abandoned_guids: HashSet::new(),
            callbacks_remaining: 0,
            started_at: None,
        }
    }
}

pub(super) struct F2CheckpointState {
    phase: AtomicU8,
    lazy_lock: Mutex<LazyWaitState>,
    lazy_cv: Condvar,
    done_cv: Condvar,
    runtime: Mutex<CheckpointRuntime>,
    /// Strict leaf `(seq, Condvar)` woken whenever `phase` returns to `Rest`
    /// or an `F2Session` releases its slots. Never held across any other lock.
    admission_wait: (Mutex<u64>, Condvar),
}

impl Default for F2CheckpointState {
    fn default() -> Self {
        Self {
            phase: AtomicU8::new(F2CheckpointPhase::Rest as u8),
            lazy_lock: Mutex::default(),
            lazy_cv: Condvar::new(),
            done_cv: Condvar::new(),
            runtime: Mutex::default(),
            admission_wait: (Mutex::new(0), Condvar::new()),
        }
    }
}

impl F2CheckpointState {
    #[inline(always)]
    pub(super) fn phase(&self) -> F2CheckpointPhase {
        F2CheckpointPhase::from_u8(self.phase.load(Ordering::Acquire))
    }

    pub(super) fn admission_seq(&self) -> u64 {
        *self
            .admission_wait
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    pub(super) fn wait_admission_change(&self, seq: u64, wait: Duration) {
        let guard = self
            .admission_wait
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if *guard == seq {
            let _ = self
                .admission_wait
                .1
                .wait_timeout(guard, wait)
                .unwrap_or_else(|e| e.into_inner());
        }
    }

    pub(super) fn notify_admission_waiters(&self) {
        let mut seq = self
            .admission_wait
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *seq = seq.wrapping_add(1);
        self.admission_wait.1.notify_all();
    }

    pub(super) fn is_pending_for(&self, guid: Guid) -> bool {
        if self.phase() == F2CheckpointPhase::Rest {
            return false;
        }
        self.runtime
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pending_callbacks
            .contains_key(&guid)
    }

    pub(super) fn hot_compaction_ceiling(&self) -> Option<Address> {
        if self.phase() != F2CheckpointPhase::ColdStoreCheckpoint {
            return None;
        }
        let rt = self.runtime.lock().unwrap_or_else(|e| e.into_inner());
        if rt.cold_status == StoreCheckpointStatus::Requested {
            rt.hot_checkpoint_ceiling
        } else {
            None
        }
    }

    pub(super) fn notify_compaction_done(&self) {
        if self.phase() != F2CheckpointPhase::ColdStoreCheckpoint {
            return;
        }
        let mut lazy = self.lazy_lock.lock().unwrap_or_else(|e| e.into_inner());
        lazy.compaction_completed = true;
        self.lazy_cv.notify_all();
    }

    pub(super) fn wake_lazy_for_core_mut(&self) {
        let mut lazy = self.lazy_lock.lock().unwrap_or_else(|e| e.into_inner());
        lazy.skip_wait = true;
        self.lazy_cv.notify_all();
    }

    pub(super) fn clear_core_mut_wake(&self) {
        let mut lazy = self.lazy_lock.lock().unwrap_or_else(|e| e.into_inner());
        lazy.skip_wait = false;
    }

    pub(super) fn abort_lazy_for_drop(&self) {
        let mut lazy = self.lazy_lock.lock().unwrap_or_else(|e| e.into_inner());
        lazy.abort_wait = true;
        self.lazy_cv.notify_all();
    }

    /// Cancels any pending callback accounting for a user session whose
    /// `Drop` unwound prematurely (e.g. a user operation callback panicked
    /// during `F2Session::drop`), preventing `callbacks_remaining` from wedging.
    pub(super) fn cancel_dropped_session_callback(&self, guid: Guid) {
        if self.phase() == F2CheckpointPhase::Rest {
            return;
        }
        let mut rt = self.runtime.lock().unwrap_or_else(|e| e.into_inner());
        rt.abandoned_guids.insert(guid);
        if rt.pending_callbacks.remove(&guid).is_some()
            && matches!(
                rt.cold_status,
                StoreCheckpointStatus::Finished | StoreCheckpointStatus::Failed
            )
        {
            rt.callbacks_remaining = rt.callbacks_remaining.saturating_sub(1);
            if rt.callbacks_remaining == 0 {
                rt.callback = None;
                rt.hot_driver_guid = None;
                rt.hot_checkpoint_ceiling = None;
                rt.cold_status = StoreCheckpointStatus::Idle;
                self.phase
                    .store(F2CheckpointPhase::Rest as u8, Ordering::Release);
                self.done_cv.notify_all();
                drop(rt);
                self.notify_admission_waiters();
            }
        }
    }

    /// Delivers the joint checkpoint `LogCallback` on the calling `F2Session`
    /// thread once the cold checkpoint has reached a terminal state.
    #[inline(always)]
    pub(super) fn heavy_enter(&self, guid: Guid) {
        if self.phase() == F2CheckpointPhase::Rest {
            return;
        }
        self.heavy_enter_slow(guid);
    }

    #[cold]
    #[inline(never)]
    fn heavy_enter_slow(&self, guid: Guid) {
        let delivery = {
            let mut rt = self.runtime.lock().unwrap_or_else(|e| e.into_inner());
            if matches!(
                rt.cold_status,
                StoreCheckpointStatus::Finished | StoreCheckpointStatus::Failed
            ) {
                rt.pending_callbacks
                    .remove(&guid)
                    .map(|psn| (rt.callback.clone(), rt.joint_result, psn))
            } else {
                None
            }
        };
        let Some((cb, status, psn)) = delivery else {
            return;
        };
        struct CallbackCompleteGuard<'a>(&'a F2CheckpointState);
        impl Drop for CallbackCompleteGuard<'_> {
            fn drop(&mut self) {
                let mut rt = self.0.runtime.lock().unwrap_or_else(|e| e.into_inner());
                rt.callbacks_remaining = rt.callbacks_remaining.saturating_sub(1);
                if rt.callbacks_remaining == 0 {
                    rt.callback = None;
                    rt.hot_driver_guid = None;
                    rt.hot_checkpoint_ceiling = None;
                    rt.cold_status = StoreCheckpointStatus::Idle;
                    self.0
                        .phase
                        .store(F2CheckpointPhase::Rest as u8, Ordering::Release);
                    self.0.done_cv.notify_all();
                    drop(rt);
                    self.0.notify_admission_waiters();
                }
            }
        }
        let _guard = CallbackCompleteGuard(self);
        if let Some(cb) = cb {
            cb(status, psn);
        }
    }
}

/// Persistent or memory-hot F2 layout. The cold index stores 32 slots per block.
#[derive(Clone, Debug)]
pub struct F2Config {
    pub root: PathBuf,
    /// Directory relative to the F2 root, or empty (`""`) for a memory-only (`NullDevice`) hot tier.
    pub hot_dir: PathBuf,
    /// Directory relative to the F2 root, with separate data and index children.
    pub cold_dir: PathBuf,
    pub hot_index_buckets: u64,
    pub cold_index_buckets: u64,
    pub hot_log: LogConfig,
    pub cold_log: LogConfig,
    /// Page geometry of the cold index's own log and its in-memory window.
    pub cold_index_log: LogConfig,
    /// When true, pre-allocate all hot log frames upfront.
    pub hot_pre_allocate: bool,
    /// When true, pre-allocate all cold data log frames upfront.
    pub cold_pre_allocate: bool,
    /// When true, pre-allocate all cold index log frames upfront.
    pub cold_index_pre_allocate: bool,
    /// Enable unbuffered direct I/O (`O_DIRECT` on Linux, `FILE_FLAG_NO_BUFFERING` on Windows) on F2 `FileDevice`s.
    pub direct: bool,
    /// log2 of segment file size in bytes for F2 `FileDevice`s (range `9..=62`).
    pub segment_bits: u32,
    /// Number of I/O worker threads per F2 `FileDevice` (range `1..=256`).
    pub io_threads: usize,
    /// Asynchronous I/O backend for F2 storage devices. Default: `IoBackend::ThreadPool`.
    pub io_backend: IoBackend,
    /// Maximum concurrent in-flight async reads per underlying store (`0` disables throttling).
    pub max_pending_ios: usize,
    /// Maximum number of segment file descriptors kept open per `FileDevice` (`0` uses [`DEFAULT_MAX_OPEN_SEGMENTS`]).
    pub max_open_segments: usize,
    /// Maximum number of completed/un-resumed session serials retained per checkpoint epoch (`0` uses `DEFAULT_MAX_COMPLETED_SESSIONS.max(max_sessions)`).
    pub max_completed_sessions: usize,
    /// Maximum concurrent user session slots (`0` uses [`crate::core::MAX_SESSIONS`], max [`crate::core::MAX_CONFIGURABLE_SLOTS`]).
    pub max_sessions: usize,
    pub hot_read_cache: Option<ReadCacheConfig>,
    pub hot_compaction: Option<AutoCompactionConfig>,
    pub cold_compaction: Option<AutoCompactionConfig>,
}

impl F2Config {
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            hot_dir: "hot".into(),
            cold_dir: "cold".into(),
            hot_index_buckets: 1 << 20,
            cold_index_buckets: 1 << 14,
            hot_log: LogConfig::default(),
            cold_log: LogConfig::default(),
            cold_index_log: LogConfig::default(),
            hot_pre_allocate: false,
            cold_pre_allocate: false,
            cold_index_pre_allocate: false,
            direct: false,
            segment_bits: 30,
            io_threads: 8,
            io_backend: IoBackend::ThreadPool,
            max_pending_ios: DEFAULT_MAX_PENDING_IOS,
            max_open_segments: DEFAULT_MAX_OPEN_SEGMENTS,
            max_completed_sessions: DEFAULT_MAX_COMPLETED_SESSIONS,
            max_sessions: crate::core::epoch::MAX_SLOTS,
            hot_read_cache: None,
            hot_compaction: None,
            cold_compaction: None,
        }
    }

    /// Matches C++ FASTER's `f2.h` and `DEFAULT_F2_COMPACTION_CONFIG` defaults:
    /// hot log mutable fraction `0.6`, cold log mutable fraction `0.0`,
    /// hot compaction enabled (1 GiB budget / 80% trigger / 20% compact / 256 MiB max / 250ms / 4 threads),
    /// cold compaction enabled (8 GiB budget / 90% trigger / 10% compact / 1 GiB max / 250ms / 4 threads).
    pub fn with_cpp_defaults(root: impl Into<PathBuf>) -> Self {
        Self {
            hot_log: LogConfig {
                mutable_fraction: 0.6,
                ..LogConfig::default()
            },
            cold_log: LogConfig {
                mutable_fraction: 0.0,
                ..LogConfig::default()
            },
            hot_compaction: Some(AutoCompactionConfig::default_f2_hot()),
            cold_compaction: Some(AutoCompactionConfig::default_f2_cold()),
            ..Self::new(root)
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct RetainedFloor {
    hot: Address,
    cold: Address,
    index: Address,
}

impl RetainedFloor {
    fn from_catalog(catalog: &Catalog) -> Self {
        let current = &catalog.current;
        let previous = catalog.previous.as_ref().unwrap_or(current);
        Self {
            hot: current.hot.begin.min(previous.hot.begin),
            cold: current.cold.begin.min(previous.cold.begin),
            index: current.index.begin.min(previous.index.begin),
        }
    }

    fn as_array(self) -> [Address; 3] {
        [self.hot, self.cold, self.index]
    }
}

pub(super) struct SessionHistory {
    completed: BTreeMap<Guid, (u64, u64)>,
    order: VecDeque<(u64, Guid)>,
    next_seq: u64,
    max_completed: usize,
    evicted_count: u64,
    pub(super) resumable: BTreeMap<Guid, u64>,
}

impl Default for SessionHistory {
    fn default() -> Self {
        Self::with_max_completed(DEFAULT_MAX_COMPLETED_SESSIONS)
    }
}

struct SessionSnapshot {
    /// Completed sessions sorted by `seq` ascending (newest last).
    completed: Vec<(u64, Guid, u64)>,
    /// Un-resumed recovered sessions carried forward from prior recovery.
    resumable: BTreeMap<Guid, u64>,
    snapshot_seq: u64,
    max_completed: usize,
}

struct MergedSessions {
    sessions: BTreeMap<Guid, u64>,
    remove_from_resumable: Vec<Guid>,
    evicted: u64,
}

impl SessionSnapshot {
    fn merge(&self, participating: impl IntoIterator<Item = (Guid, u64)>) -> MergedSessions {
        let mut sessions = BTreeMap::new();
        let mut superseded = HashSet::new();
        let mut remove_from_resumable = Vec::new();
        let mut evicted = 0u64;

        // Priority 1: Active participating sessions are always persisted.
        for (guid, serial) in participating {
            sessions.insert(guid, serial);
            superseded.insert(guid);
            if self.resumable.contains_key(&guid) {
                remove_from_resumable.push(guid);
            }
        }

        // Priority 2: Recently completed sessions, newest `seq` first.
        for &(_seq, guid, serial) in self.completed.iter().rev() {
            if !superseded.insert(guid) {
                continue;
            }
            if self.resumable.contains_key(&guid) {
                remove_from_resumable.push(guid);
            }
            if sessions.len() < self.max_completed {
                sessions.insert(guid, serial);
            } else {
                evicted = evicted.saturating_add(1);
            }
        }

        // Priority 3: Un-resumed recovered sessions carried forward.
        for (&guid, &serial) in &self.resumable {
            if !superseded.insert(guid) {
                continue;
            }
            if sessions.len() < self.max_completed {
                sessions.insert(guid, serial);
            } else {
                evicted = evicted.saturating_add(1);
                remove_from_resumable.push(guid);
            }
        }

        MergedSessions {
            sessions,
            remove_from_resumable,
            evicted,
        }
    }
}

impl SessionHistory {
    fn with_max_completed(max_completed: usize) -> Self {
        let limit = if max_completed == 0 {
            DEFAULT_MAX_COMPLETED_SESSIONS
        } else {
            max_completed
        };
        Self {
            completed: BTreeMap::new(),
            order: VecDeque::new(),
            next_seq: 0,
            max_completed: limit,
            evicted_count: 0,
            resumable: BTreeMap::new(),
        }
    }

    pub(super) fn evicted_count(&self) -> u64 {
        self.evicted_count
    }

    pub(super) fn record(&mut self, guid: Guid, serial: u64) {
        self.resumable.remove(&guid);
        let seq = self.next_seq;
        self.next_seq = self.next_seq.wrapping_add(1);
        self.completed.insert(guid, (serial, seq));
        self.order.push_back((seq, guid));
        while self.completed.len() > self.max_completed {
            let Some((old_seq, old_guid)) = self.order.pop_front() else {
                break;
            };
            if self
                .completed
                .get(&old_guid)
                .is_some_and(|&(_, current_seq)| current_seq == old_seq)
            {
                self.completed.remove(&old_guid);
                self.evicted_count = self.evicted_count.saturating_add(1);
            }
        }
        if self.order.len() > self.max_completed.saturating_mul(2) {
            self.order.retain(|&(seq, guid)| {
                self.completed
                    .get(&guid)
                    .is_some_and(|&(_, current_seq)| current_seq == seq)
            });
        }
    }

    #[cfg(test)]
    fn snapshot_completed(&self) -> BTreeMap<Guid, u64> {
        self.completed
            .iter()
            .map(|(&guid, &(serial, _))| (guid, serial))
            .collect()
    }

    fn snapshot_for_checkpoint(&self) -> SessionSnapshot {
        let mut completed: Vec<(u64, Guid, u64)> = self
            .completed
            .iter()
            .map(|(&guid, &(serial, seq))| (seq, guid, serial))
            .collect();
        completed.sort_unstable_by_key(|&(seq, _, _)| seq);
        SessionSnapshot {
            completed,
            resumable: self.resumable.clone(),
            snapshot_seq: self.next_seq,
            max_completed: self.max_completed,
        }
    }

    fn clear_completed(&mut self) {
        self.completed.clear();
        self.order.clear();
    }

    fn clear_completed_up_to(&mut self, snapshot_seq: u64) {
        self.completed
            .retain(|_, &mut (_, seq)| seq >= snapshot_seq);
        self.order.retain(|&(seq, guid)| {
            seq >= snapshot_seq
                && self
                    .completed
                    .get(&guid)
                    .is_some_and(|&(_, current_seq)| current_seq == seq)
        });
    }

    fn commit_checkpoint(&mut self, snapshot_seq: u64, merged: &MergedSessions, quiescent: bool) {
        if quiescent {
            self.clear_completed();
        } else {
            self.clear_completed_up_to(snapshot_seq);
        }
        for guid in &merged.remove_from_resumable {
            self.resumable.remove(guid);
        }
        self.evicted_count = self.evicted_count.saturating_add(merged.evicted);
    }
}

#[derive(Clone, Copy, Debug)]
struct FloorState {
    retained: Option<RetainedFloor>,
    in_flight: [Address; 3],
}

impl Default for FloorState {
    fn default() -> Self {
        Self {
            retained: None,
            in_flight: [Address::MAX; 3],
        }
    }
}

impl FloorState {
    fn effective(&self) -> [Address; 3] {
        let retained = self
            .retained
            .map_or([Address::MAX; 3], RetainedFloor::as_array);
        [
            retained[0].min(self.in_flight[0]),
            retained[1].min(self.in_flight[1]),
            retained[2].min(self.in_flight[2]),
        ]
    }
}

pub(super) struct Persistence {
    root: PathBuf,
    pub(super) sessions: Mutex<SessionHistory>,
    floors: RwLock<FloorState>,
    recovering: bool,
}

impl Persistence {
    fn catalog(&self) -> PathBuf {
        self.root.join("f2-checkpoints")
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
        validate_device_params(config.segment_bits, config.io_threads)?;
        if !config.hot_index_buckets.is_power_of_two() || config.hot_index_buckets > i32::MAX as u64
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "hot_index_buckets must be a power of two in 1..=i32::MAX",
            ));
        }
        if !config.cold_index_buckets.is_power_of_two()
            || config.cold_index_buckets > i32::MAX as u64
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cold_index_buckets must be a power of two below 2^31",
            ));
        }
        if config.max_sessions > crate::core::epoch::MAX_CONFIGURABLE_SLOTS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_sessions exceeds MAX_CONFIGURABLE_SLOTS",
            ));
        }
        config.hot_log.validate()?;
        config.cold_log.validate()?;
        config.cold_index_log.validate()?;
        if config.hot_log.page_bits > config.cold_log.page_bits {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "hot_log.page_bits ({}) must not exceed cold_log.page_bits ({})",
                    config.hot_log.page_bits, config.cold_log.page_bits
                ),
            ));
        }
        if let Some(rc) = config.hot_read_cache {
            rc.log.validate()?;
        }
        if let Some(compaction) = config.hot_compaction {
            compaction.validate()?;
        }
        if let Some(compaction) = config.cold_compaction {
            compaction.validate()?;
        }
        let effective_max_sessions = if config.max_sessions == 0 {
            crate::core::epoch::MAX_SLOTS
        } else {
            config.max_sessions
        };
        let effective_max_completed = if config.max_completed_sessions == 0 {
            DEFAULT_MAX_COMPLETED_SESSIONS.max(effective_max_sessions)
        } else {
            config.max_completed_sessions
        };
        let (root, hot_path, cold) = open_directories(&config)?;
        let hot_memory_only = hot_path.is_none();
        let (persistence, ready, hot) = match hot_path {
            Some(hot_dir) => {
                let persistence = Persistence {
                    root,
                    sessions: Mutex::new(SessionHistory::with_max_completed(
                        effective_max_completed,
                    )),
                    floors: RwLock::default(),
                    recovering: false,
                };
                let ready = !persistence.catalog().try_exists()?;
                let hot = FasterKv::open(StoreConfig {
                    filepath: Some(hot_dir.join("log")),
                    checkpoint_dir: Some(hot_dir.join("checkpoints")),
                    index_buckets: config.hot_index_buckets,
                    pre_allocate: config.hot_pre_allocate,
                    direct: config.direct,
                    segment_bits: config.segment_bits,
                    io_threads: config.io_threads,
                    io_backend: config.io_backend,
                    max_pending_ios: config.max_pending_ios,
                    max_open_segments: config.max_open_segments,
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
                    pre_allocate: config.hot_pre_allocate,
                    direct: config.direct,
                    segment_bits: config.segment_bits,
                    io_threads: config.io_threads,
                    io_backend: config.io_backend,
                    max_pending_ios: config.max_pending_ios,
                    max_open_segments: config.max_open_segments,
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
        let cold = ColdStore::open_with_sessions(
            &cold,
            config.cold_index_buckets,
            config.cold_index_log,
            DeviceOptions {
                pre_allocate: config.cold_index_pre_allocate,
                direct: config.direct,
                segment_bits: config.segment_bits,
                io_threads: config.io_threads,
                io_backend: config.io_backend,
                max_pending_ios: config.max_pending_ios,
                max_open_segments: config.max_open_segments,
            },
            config.cold_log,
            DeviceOptions {
                pre_allocate: config.cold_pre_allocate,
                direct: config.direct,
                segment_bits: config.segment_bits,
                io_threads: config.io_threads,
                io_backend: config.io_backend,
                max_pending_ios: config.max_pending_ios,
                max_open_segments: config.max_open_segments,
            },
            effective_max_sessions,
        )?;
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
        Ok(store)
    }

    /// Starts a caller-owned background compaction handle using the configured
    /// F2 compaction policies. Stops any store-owned background worker first so
    /// there are never duplicate compaction threads.
    ///
    /// Must not be called while holding an active un-refreshed session on the
    /// current thread if a store-owned background compaction worker is active.
    pub fn spawn_configured_compaction(
        self: &Arc<Self>,
    ) -> Option<crate::core::auto_compact::AutoCompaction> {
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
            crate::core::observe::trace_info!(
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
                crate::core::observe::trace_warn!(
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
    ) -> Result<crate::core::CompactionResult, Status> {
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
    ) -> Result<crate::core::CompactionResult, Status> {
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

    /// Returns the currently published checkpoint token.
    pub fn latest_checkpoint(&self) -> Result<Guid, Status> {
        let p = self
            .inner
            .persistent
            .as_ref()
            .ok_or(Status::InvalidArgument)?;
        Catalog::read(&p.catalog())?
            .map(|catalog| catalog.current.token)
            .ok_or(Status::NotFound)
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
        crate::core::observe::trace_info!("f2 quiescent checkpoint started");
        let result = self.checkpoint_inner_body();
        let elapsed_us = started_at.elapsed().as_micros().min(u64::MAX as u128) as u64;
        #[cfg(feature = "stats")]
        if track_stats {
            self.maintenance_stats
                .record_checkpoint_finish(result.is_ok(), elapsed_us);
        }
        match &result {
            Ok(token) => crate::core::observe::trace_info!(
                token = %token,
                elapsed_us = elapsed_us,
                "f2 quiescent checkpoint completed"
            ),
            Err(status) => crate::core::observe::trace_warn!(
                status = ?status,
                elapsed_us = elapsed_us,
                "f2 quiescent checkpoint failed"
            ),
        }
        result
    }

    fn checkpoint_inner_body(&mut self) -> Result<Guid, Status> {
        let p = self.persistent.as_mut().ok_or(Status::InvalidArgument)?;
        let path = p.catalog();
        let old = Catalog::read(&path)?;
        let hot_dirs = self
            .hot
            .inner
            .dirs
            .as_ref()
            .expect("persistent hot directories");
        let hot_token = checkpoint_hot(&self.hot)?;
        let cold_token = match self.cold.checkpoint() {
            Ok(tok) => tok,
            Err(status) => {
                remove_checkpoint_token(hot_dirs, hot_token);
                return Err(status);
            }
        };
        let cold_dirs = self
            .cold
            .data_store()
            .inner
            .dirs
            .as_ref()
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
        let hot = match Component::read(hot_dirs, &self.hot.inner.hlog, hot_token) {
            Ok(c) => c,
            Err(status) => {
                cleanup_all();
                return Err(status);
            }
        };
        let cold = match Component::read(cold_dirs, &self.cold.data_store().inner.hlog, cold_token)
        {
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
            (hot, hot_dirs, &self.hot.inner.hlog),
            (cold, cold_dirs, &self.cold.data_store().inner.hlog),
            (index, index_dirs, cold_index.log()),
        ] {
            if component.begin != log.begin.load() || component.end != log.tail() {
                cleanup_all();
                return Err(Status::Corruption);
            }
            if log.sync_device().is_err() || sync_checkpoint_dirs(dirs, &p.root).is_err() {
                cleanup_all();
                return Err(Status::IoError);
            }
        }
        let snapshot = p
            .sessions
            .get_mut()
            .unwrap_or_else(|e| e.into_inner())
            .snapshot_for_checkpoint();
        let merged = snapshot.merge(std::iter::empty());
        let token = Guid::new();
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
        if let Err(status) = catalog.write(&path) {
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
            crate::core::observe::trace_info!(
                token = %joint_token,
                elapsed_us = elapsed_us,
                "f2 concurrent checkpoint completed"
            );
        } else {
            crate::core::observe::trace_warn!(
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
            .inner
            .dirs
            .as_ref()
            .expect("persistent hot directories");
        let cold_dirs = self
            .cold
            .data_store()
            .inner
            .dirs
            .as_ref()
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

        let hot_driver = self.hot.try_start_session();
        let driver_guid = hot_driver.as_ref().map(Session::guid);
        self.checkpoint
            .runtime
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .hot_driver_guid = driver_guid;
        let hot_done = Arc::new((Mutex::new(None::<Status>), Condvar::new()));
        let hot_done_cb = hot_done.clone();
        let core_cb = self.clone();
        let session_log: crate::core::cpr::SessionLogCallback =
            Arc::new(move |guid, _status, serial| {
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
        let Some(hot_token) = self.hot.inner.checkpoint_with_hooks(
            None,
            None,
            Some(session_log),
            Some(Box::new(move |status| {
                let mut guard = hot_done_cb.0.lock().unwrap_or_else(|e| e.into_inner());
                *guard = Some(status);
                hot_done_cb.1.notify_all();
            })),
        ) else {
            drop(hot_driver);
            self.clear_in_flight_floors(p);
            let guids: Vec<Guid> = self
                .active_user_guids
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .iter()
                .copied()
                .collect();
            self.finish_run(Status::IoError, Some(guids));
            return;
        };

        let hot_status = if let Some(mut driver) = hot_driver {
            let status = loop {
                driver.complete_pending(false);
                if let Some(status) = *hot_done.0.lock().unwrap_or_else(|e| e.into_inner()) {
                    break status;
                }
                std::thread::yield_now();
            };
            drop(driver);
            status
        } else {
            loop {
                let guard = hot_done.0.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(status) = *guard {
                    break status;
                }
                let (guard, _) = hot_done
                    .1
                    .wait_timeout(guard, Duration::from_millis(1))
                    .unwrap_or_else(|e| e.into_inner());
                if let Some(status) = *guard {
                    break status;
                }
                drop(guard);
                self.hot.inner.advance_abandoned_if_empty();
            }
        };
        if hot_status != Status::Ok {
            remove_checkpoint_token(hot_dirs, hot_token);
            self.clear_in_flight_floors(p);
            self.finish_run(hot_status, None);
            return;
        }

        let (hot_component, hot_start) =
            match Component::read_with_start(hot_dirs, &self.hot.inner.hlog, hot_token) {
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
            let (cold_token, index_token) = match self.cold.checkpoint_concurrent() {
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
                match Component::read(cold_dirs, &self.cold.data_store().inner.hlog, cold_token) {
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
                (hot_dirs, &self.hot.inner.hlog),
                (cold_dirs, &self.cold.data_store().inner.hlog),
                (index_dirs, self.cold.cold_index().log()),
            ] {
                if log.sync_device().is_err() || sync_checkpoint_dirs(dirs, &p.root).is_err() {
                    cleanup_all();
                    return Err(Status::IoError);
                }
            }
            let path = p.catalog();
            let old = match Catalog::read(&path) {
                Ok(old) => old,
                Err(status) => {
                    cleanup_all();
                    return Err(status);
                }
            };
            let merged = session_snapshot.merge(participating_sessions);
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
            if let Err(status) = catalog.write(&path) {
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
        let path = p.catalog();
        let catalog = Catalog::read(&path)?.ok_or(Status::NotFound)?;
        let older = catalog.current.token != token;
        let generation = if older {
            catalog
                .previous
                .clone()
                .filter(|previous| previous.token == token)
                .ok_or(Status::NotFound)?
        } else {
            catalog.current.clone()
        };

        let hot_dirs = self
            .hot
            .inner
            .dirs
            .as_ref()
            .expect("persistent hot directories");
        let cold_dirs = self
            .cold
            .data_store()
            .inner
            .dirs
            .as_ref()
            .expect("persistent cold directories");
        let index_dirs = self.cold.cold_index().checkpoint_dirs();
        generation.hot.verify(hot_dirs, &self.hot.inner.hlog)?;
        generation
            .cold
            .verify(cold_dirs, &self.cold.data_store().inner.hlog)?;
        generation
            .index
            .verify(index_dirs, self.cold.cold_index().log())?;
        if self.cold.paired_index_token(generation.cold.token)? != generation.index.token {
            return Err(Status::Corruption);
        }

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
        // When rolling back to `catalog.previous`, atomically persist the
        // target catalog BEFORE `hot.recover`/`cold.recover` mutate on-disk log
        // segments (which set `INVALID_BIT` on `catalog.current`'s `v + 1`
        // records). Otherwise a crash or error mid-recovery would leave
        // `f2-checkpoints` pointing to a silently corrupted `catalog.current`.
        let active_catalog = if older {
            let updated = Catalog {
                current: generation.clone(),
                previous: None,
            };
            updated.write(&path)?;
            updated
        } else {
            catalog
        };
        self.hot
            .recover(generation.hot.token, generation.hot.token)?;
        self.cold.recover(generation.cold.token)?;
        {
            let floors = p.floors.get_mut().unwrap_or_else(|e| e.into_inner());
            floors.retained = Some(RetainedFloor::from_catalog(&active_catalog));
            floors.in_flight = [Address::MAX; 3];
        }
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
        self.reclaim_retired_checkpoints(&active_catalog);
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

    fn reclaim_retired_checkpoints(&self, catalog: &Catalog) {
        let hot_dirs = self
            .hot
            .inner
            .dirs
            .as_ref()
            .expect("persistent hot directories");
        let cold_dirs = self
            .cold
            .data_store()
            .inner
            .dirs
            .as_ref()
            .expect("persistent cold directories");
        let index_dirs = self.cold.cold_index().checkpoint_dirs();
        let current = &catalog.current;
        let previous = catalog.previous.as_ref();
        for (dirs, kept_current, kept_previous) in [
            (hot_dirs, current.hot.token, previous.map(|g| g.hot.token)),
            (
                cold_dirs,
                current.cold.token,
                previous.map(|g| g.cold.token),
            ),
            (
                index_dirs,
                current.index.token,
                previous.map(|g| g.index.token),
            ),
        ] {
            prune_checkpoint_dirs(dirs, kept_current, kept_previous);
        }
    }
}

fn remove_checkpoint_token(dirs: &CheckpointDirs, token: Guid) {
    dirs.remove(token);
}

fn prune_checkpoint_dirs(dirs: &CheckpointDirs, current: Guid, previous: Option<Guid>) {
    let mut keep = Vec::with_capacity(2);
    keep.push(current);
    if let Some(prev) = previous {
        keep.push(prev);
    }
    let _ = dirs.prune_except(&keep);
}

fn open_directories(config: &F2Config) -> io::Result<(PathBuf, Option<PathBuf>, PathBuf)> {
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

    let root = directory(&config.root)?;
    validate_relative(&config.cold_dir)?;
    let cold = directory(&root.join(&config.cold_dir))?;
    let data = directory(&cold.join("data"))?;
    let index = directory(&cold.join("index"))?;

    let hot = if config.hot_dir.as_os_str().is_empty() {
        None
    } else {
        validate_relative(&config.hot_dir)?;
        Some(directory(&root.join(&config.hot_dir))?)
    };

    let mut pairs = vec![(&data, &index)];
    if let Some(hot_dir) = hot.as_ref() {
        pairs.push((hot_dir, &cold));
        pairs.push((hot_dir, &data));
        pairs.push((hot_dir, &index));
    }
    let independent = pairs
        .iter()
        .all(|(a, b)| !a.starts_with(b) && !b.starts_with(a));
    let mut children = vec![&cold, &data, &index];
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
    Ok((root, hot, cold))
}

fn checkpoint_hot<K: Key, V: Value>(store: &FasterKv<K, V>) -> Result<Guid, Status> {
    let mut session = store.try_start_session().ok_or(Status::Aborted)?;
    let result = Arc::new(Mutex::new(Status::Pending));
    let completed = result.clone();
    let token = store
        .checkpoint(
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

fn sync_checkpoint_dirs(dirs: &CheckpointDirs, root: &Path) -> io::Result<()> {
    for child in ["index-checkpoints", "cpr-checkpoints"] {
        crate::core::file_io::sync_dir(&dirs.root.join(child))?;
    }
    for dir in dirs
        .root
        .ancestors()
        .take_while(|dir| dir.starts_with(root))
    {
        crate::core::file_io::sync_dir(dir)?;
    }
    if root.parent().is_some() {
        crate::core::file_io::sync_dir(crate::core::file_io::parent_dir(root))?;
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Component {
    token: Guid,
    version: u64,
    page_bits: u64,
    begin: Address,
    end: Address,
}

impl Component {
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
            || log.flushed_address < log.final_address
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

    fn encode(self, output: Encoder) -> Encoder {
        output
            .u128(self.token.0)
            .u64(self.version)
            .u64(self.page_bits)
            .u64(self.begin.control())
            .u64(self.end.control())
    }

    fn decode(input: &mut Decoder<'_>) -> io::Result<Self> {
        let token = Guid(input.u128()?);
        let version = input.u64()?;
        let page_bits = input.u64()?;
        let begin = input.u64()?;
        let end = input.u64()?;
        if begin > end || end > Address::MAX.control() {
            return Err(corruption());
        }
        Ok(Self {
            token,
            version,
            page_bits,
            begin: Address::from_control(begin),
            end: Address::from_control(end),
        })
    }
}

#[derive(Clone)]
struct Generation {
    token: Guid,
    hot: Component,
    cold: Component,
    index: Component,
    sessions: BTreeMap<Guid, u64>,
}

impl Generation {
    fn encode(&self, output: Encoder) -> Encoder {
        let output = self.hot.encode(output.u128(self.token.0));
        let output = self.cold.encode(output);
        let output = self.index.encode(output).u64(self.sessions.len() as u64);
        self.sessions.iter().fold(output, |output, (guid, serial)| {
            output.u128(guid.0).u64(*serial)
        })
    }

    fn decode(input: &mut Decoder<'_>) -> io::Result<Self> {
        let token = Guid(input.u128()?);
        let hot = Component::decode(input)?;
        let cold = Component::decode(input)?;
        let index = Component::decode(input)?;
        let mut sessions = BTreeMap::new();
        let count = input.u64()?;
        if count > (input.remaining() / 24) as u64 {
            return Err(corruption());
        }
        for _ in 0..count {
            if sessions.insert(Guid(input.u128()?), input.u64()?).is_some() {
                return Err(corruption());
            }
        }
        Ok(Self {
            token,
            hot,
            cold,
            index,
            sessions,
        })
    }
}

struct Catalog {
    current: Generation,
    previous: Option<Generation>,
}

impl Catalog {
    fn read(path: &Path) -> Result<Option<Self>, Status> {
        let bytes = match crate::core::checkpoint::read_bounded_metadata(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(read_error(error)),
        };
        let decoded = (|| {
            let mut input = Decoder::new_checked(&bytes)?;
            input.magic(MAGIC)?;
            if input.u64()? != FORMAT {
                return Err(corruption());
            }
            let count = input.u64()?;
            if !(1..=2).contains(&count) {
                return Err(corruption());
            }
            let current = Generation::decode(&mut input)?;
            let previous = if count == 2 {
                Some(Generation::decode(&mut input)?)
            } else {
                None
            };
            input.finish()?;
            Ok(Self { current, previous })
        })();
        decoded.map(Some).map_err(read_error)
    }

    fn write(&self, path: &Path) -> Result<(), Status> {
        let mut output = Encoder::new(MAGIC)
            .u64(FORMAT)
            .u64(if self.previous.is_some() { 2 } else { 1 });
        output = self.current.encode(output);
        if let Some(previous) = &self.previous {
            output = previous.encode(output);
        }
        write_durable(path, &output.into_checked_bytes()).map_err(|_| Status::IoError)
    }
}

fn corruption() -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, "invalid F2 checkpoint catalog")
}

fn read_error(error: io::Error) -> Status {
    if error.kind() == io::ErrorKind::InvalidData {
        Status::Corruption
    } else {
        Status::IoError
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::core::device::FileDevice;
    use crate::core::{KeyContext, ReadContext, RmwContext, UpsertContext, ValueSlot};
    use std::cell::Cell;
    use std::rc::Rc;

    #[test]
    fn forged_huge_session_count_in_catalog_returns_corruption_without_oom() {
        let dir = std::env::temp_dir().join(format!("raster-f2-forged-count-{}", Guid::new()));
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("f2-checkpoints");
        let comp = Component {
            token: Guid::new(),
            version: 1,
            page_bits: 12,
            begin: Address::new(0, 64),
            end: Address::new(0, 64),
        };
        let output = Encoder::new(MAGIC).u64(FORMAT).u64(1).u128(Guid::new().0);
        let output = comp.encode(output);
        let output = comp.encode(output);
        let output = comp.encode(output).u64(u64::MAX / 24);
        write_durable(&path, &output.into_checked_bytes()).unwrap();
        assert_eq!(Catalog::read(&path).err(), Some(Status::Corruption));
        fs::remove_dir_all(&dir).unwrap();
    }

    type Store = F2Kv<u64, u64>;

    struct Fixture {
        config: F2Config,
    }

    impl Fixture {
        fn new() -> Self {
            let log = LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            };
            Self {
                config: F2Config {
                    hot_index_buckets: 256,
                    cold_index_buckets: 256,
                    hot_log: log,
                    cold_log: log,
                    cold_index_log: log,
                    ..F2Config::new(std::env::temp_dir().join(format!("raster-f2-{}", Guid::new())))
                },
            }
        }

        fn open(&self) -> Store {
            Store::open(self.config.clone()).unwrap()
        }

        fn open_with_short_hot_segments(&self) -> Store {
            let mut store = self.open();
            let hot = self.config.root.join("hot");
            let device = FileDevice::open_with(hot.join("log"), 12, 2, false).unwrap();
            store.core_mut().hot = FasterKv::with_device(
                StoreConfig {
                    checkpoint_dir: Some(hot.join("checkpoints")),
                    index_buckets: self.config.hot_index_buckets,
                    log: self.config.hot_log,
                    ..StoreConfig::default()
                },
                Arc::new(device),
            );
            store
        }

        fn open_with_short_segments(&self) -> Store {
            let mut store = self.open_with_short_hot_segments();
            let cold = self.config.root.join("cold");
            store.core_mut().cold = ColdStore::open_with_segment_bits(
                &cold,
                self.config.cold_index_buckets,
                self.config.cold_index_log,
                self.config.cold_log,
                12,
            )
            .unwrap();
            store
        }
    }

    impl Drop for Fixture {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.config.root);
        }
    }

    #[derive(Clone)]
    struct Put(u64);

    // SAFETY: The context owns a complete fixed-size key.
    unsafe impl KeyContext<u64> for Put {
        fn key(&self) -> &u64 {
            &self.0
        }
    }

    // SAFETY: put initializes the fixed-size destination, and in-place
    // mutation is declined.
    unsafe impl UpsertContext<u64, u64> for Put {
        fn put(&mut self, slot: ValueSlot<'_, u64>) {
            slot.write(self.0);
        }

        fn put_atomic(&mut self, _: &u64) -> bool {
            false
        }
    }

    #[test]
    fn retains_the_previous_generation_until_the_next_publication() {
        let fixture = Fixture::new();
        let mut store = fixture.open_with_short_hot_segments();
        {
            let mut session = store.try_start_session().unwrap();
            for key in 0..1024 {
                assert_eq!(session.upsert(&mut Put(key), key + 1), Status::Ok);
            }
        }
        let first = store.checkpoint().unwrap();
        let segment = fixture.config.root.join("hot/log/log.0");
        assert!(segment.is_file());

        let cutoff = store.hot_compaction_limit();
        assert!(cutoff.page() > 0);
        let result = store.compact_hot_with_checkpoint(cutoff, 2).unwrap();
        assert_eq!(result.begin_address, cutoff);
        let second = result.checkpoint.unwrap().unwrap();
        assert!(segment.is_file());
        let third = store.checkpoint().unwrap();
        assert!(!segment.exists());
        drop(store);

        let mut reopened = fixture.open_with_short_hot_segments();
        assert_eq!(reopened.latest_checkpoint(), Ok(third));
        assert_eq!(reopened.recover(first), Err(Status::NotFound));
        reopened.recover(second).unwrap();
        assert_eq!(reopened.latest_checkpoint(), Ok(second));
    }

    #[test]
    fn component_checkpoint_failures_leave_the_catalog_visible() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let previous = store.checkpoint().unwrap();
        for relative in [
            "hot/checkpoints/index-checkpoints",
            "cold/index/checkpoints/index-checkpoints",
            "cold/data/checkpoints/index-checkpoints",
        ] {
            let target = fixture.config.root.join(relative);
            let saved = target.with_extension("saved");
            fs::rename(&target, &saved).unwrap();
            fs::write(&target, []).unwrap();
            assert_eq!(store.checkpoint(), Err(Status::IoError));
            fs::remove_file(&target).unwrap();
            fs::rename(saved, target).unwrap();
            assert_eq!(store.latest_checkpoint(), Ok(previous));
        }
        drop(store);
        fixture.open().recover(previous).unwrap();
    }

    #[test]
    fn mixed_cold_index_token_rejects_the_generation() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let previous = store.checkpoint().unwrap();
        let latest = store.checkpoint().unwrap();
        let catalog = Catalog::read(&store.inner.persistent.as_ref().unwrap().catalog())
            .unwrap()
            .unwrap();
        let cold_dir = store.inner.cold.data_store().inner.dirs.as_ref().unwrap();
        crate::core::checkpoint::write_cold_index_token(
            &cold_dir
                .index(catalog.current.cold.token)
                .join("cold-index-token"),
            catalog.previous.unwrap().index.token,
        )
        .unwrap();
        drop(store);

        let mut reopened = fixture.open();
        assert_eq!(reopened.recover(latest), Err(Status::Corruption));
        assert!(reopened.try_start_session().is_none());
        reopened.recover(previous).unwrap();
    }

    #[test]
    fn component_load_failure_poisons_the_recovery_instance() {
        let fixture = Fixture::new();
        let mut store = fixture.open();
        let latest = store.checkpoint().unwrap();
        let catalog = Catalog::read(&store.inner.persistent.as_ref().unwrap().catalog())
            .unwrap()
            .unwrap();
        let path = store
            .inner
            .cold
            .cold_index()
            .checkpoint_dirs()
            .index(catalog.current.index.token)
            .join("ht.dat");
        let original = fs::read(&path).unwrap();
        fs::remove_file(&path).unwrap();
        drop(store);

        let mut reopened = fixture.open();
        assert!(reopened.recover(latest).is_err());
        assert!(reopened.try_start_session().is_none());
        fs::write(path, original).unwrap();
        assert_eq!(reopened.recover(latest), Err(Status::Aborted));
        fixture.open().recover(latest).unwrap();
    }

    #[test]
    fn rejects_overlapping_layer_directories() {
        let fixture = Fixture::new();
        let mut config = fixture.config.clone();
        config.hot_dir = config.cold_dir.join("index");
        let result = Store::open(config);
        assert!(matches!(result, Err(error) if error.kind() == io::ErrorKind::InvalidInput));
    }

    #[test]
    fn changed_page_geometry_rejects_checkpoint_before_loading() {
        let fixture = Fixture::new();
        let latest = fixture.open().checkpoint().unwrap();
        let mut config = fixture.config.clone();
        config.cold_index_log.page_bits += 1;
        let mut reopened = Store::open(config).unwrap();
        assert_eq!(reopened.recover(latest), Err(Status::Corruption));
        assert!(reopened.try_start_session().is_none());
    }

    #[derive(Clone)]
    struct Get {
        key: u64,
        value: u64,
        done: Rc<Cell<Option<(Status, u64)>>>,
    }

    impl Get {
        fn new(key: u64) -> Self {
            Self {
                key,
                value: 0,
                done: Rc::new(Cell::new(None)),
            }
        }
    }

    // SAFETY: The context owns a complete fixed-size key.
    unsafe impl KeyContext<u64> for Get {
        fn key(&self) -> &u64 {
            &self.key
        }
    }

    impl ReadContext<u64, u64> for Get {
        fn get(&mut self, value: &u64) {
            self.value = *value;
        }

        fn on_complete(&mut self, status: Status) {
            self.done.set(Some((status, self.value)));
        }
    }

    fn read_key(session: &mut super::super::F2Session<'_, u64, u64>, key: u64, serial: u64) -> u64 {
        let mut req = Get::new(key);
        let status = session.read(&mut req, serial);
        if status == Status::Pending {
            assert!(session.complete_pending(true));
            let (done_status, value) = req.done.take().expect("completed read");
            assert_eq!(done_status, Status::Ok);
            value
        } else {
            assert_eq!(status, Status::Ok);
            req.value
        }
    }

    #[test]
    fn uncheckpointed_compaction_deletes_hot_cold_data_and_cold_index_segments() {
        let fixture = Fixture::new();
        let store = fixture.open_with_short_segments();
        {
            let mut session = store.try_start_session().unwrap();
            for key in 0..2048u64 {
                assert_eq!(session.upsert(&mut Put(key), key + 1), Status::Ok);
            }
        }
        let hot_seg0 = fixture.config.root.join("hot/log/log.0");
        assert!(hot_seg0.is_file());
        let hot_cut = store.hot_compaction_limit();
        assert!(hot_cut.page() > 0);
        assert_eq!(
            store.compact_hot(hot_cut, 2).unwrap().begin_address,
            hot_cut
        );
        assert!(
            !hot_seg0.exists(),
            "uncheckpointed hot log.0 must be deleted"
        );

        // Push more keys into cold to spill both cold/data and cold/index past segment 0.
        for round in 1..=3u64 {
            let base = round * 2048;
            {
                let mut session = store.try_start_session().unwrap();
                for key in base..base + 2048 {
                    assert_eq!(session.upsert(&mut Put(key), key + 1), Status::Ok);
                }
            }
            let cut = store.hot_compaction_limit();
            if cut > store.inner.hot.inner.hlog.begin.load() {
                let _ = store.compact_hot(cut, 2).unwrap();
            }
        }
        let cold_cut = store.cold_compaction_limit();
        assert!(cold_cut.page() > 0);
        assert_eq!(
            store.compact_cold(cold_cut, 2).unwrap().begin_address,
            cold_cut
        );
        assert!(
            !fixture.config.root.join("cold/data/log/log.0").exists(),
            "uncheckpointed cold/data log.0 must be deleted"
        );
        assert!(
            !fixture.config.root.join("cold/index/log/log.0").exists(),
            "uncheckpointed cold/index log.0 must be deleted"
        );

        let mut session = store.try_start_session().unwrap();
        for key in [0u64, 1, 500, 2048, 4096, 6143] {
            assert_eq!(read_key(&mut session, key, key + 1), key);
        }
    }

    #[test]
    fn deferred_truncation_preserves_segments_for_pending_reads_and_reclaims_on_drain_and_drop() {
        let fixture = Fixture::new();
        let store = fixture.open_with_short_segments();
        {
            let mut session = store.try_start_session().unwrap();
            for key in 0..2048u64 {
                assert_eq!(session.upsert(&mut Put(key), key + 1), Status::Ok);
            }
        }
        let hot_seg0 = fixture.config.root.join("hot/log/log.0");
        assert!(hot_seg0.is_file());

        // Part A: Pending read on hot/log/log.0 defers truncation until complete_pending drains.
        let mut reader = store.try_start_session().unwrap();
        let mut pending1 = Get::new(0);
        assert_eq!(reader.read(&mut pending1, 1), Status::Pending);
        let hot_cut = store.hot_compaction_limit();
        assert!(hot_cut.page() > 0);
        assert_eq!(
            store.compact_hot(hot_cut, 2).unwrap().begin_address,
            hot_cut
        );
        assert!(
            hot_seg0.is_file(),
            "hot log.0 must stay alive while pending read holds pin"
        );

        // Part B: Pipelined second read on the same session while still pinned.
        let mut pending2 = Get::new(1);
        let status2 = reader.read(&mut pending2, 2);
        assert!(reader.complete_pending(true));
        assert_eq!(pending1.done.take(), Some((Status::Ok, 0)));
        if status2 == Status::Pending {
            assert_eq!(pending2.done.take(), Some((Status::Ok, 1)));
        } else {
            assert_eq!(status2, Status::Ok);
            assert_eq!(pending2.value, 1);
        }
        assert!(
            !hot_seg0.exists(),
            "hot log.0 must be deleted immediately after pinning session drains"
        );
        drop(reader);

        // Part C: Drop-triggered deferred truncation on cold/data/log/log.0.
        for round in 1..=2u64 {
            let base = round * 2048;
            {
                let mut session = store.try_start_session().unwrap();
                for key in base..base + 2048 {
                    assert_eq!(session.upsert(&mut Put(key), key + 1), Status::Ok);
                }
            }
            let cut = store.hot_compaction_limit();
            if cut > store.inner.hot.inner.hlog.begin.load() {
                let _ = store.compact_hot(cut, 2).unwrap();
            }
        }
        let cold_seg0 = fixture.config.root.join("cold/data/log/log.0");
        assert!(cold_seg0.is_file());
        {
            let mut drop_reader = store.try_start_session().unwrap();
            let mut pending = Get::new(0);
            assert_eq!(drop_reader.read(&mut pending, 1), Status::Pending);
            let cold_cut = store.cold_compaction_limit();
            assert!(cold_cut.page() > 0);
            assert_eq!(
                store.compact_cold(cold_cut, 2).unwrap().begin_address,
                cold_cut
            );
            assert!(
                cold_seg0.is_file(),
                "cold/data log.0 must stay alive until pinning session drops"
            );
        }
        assert!(
            !cold_seg0.exists(),
            "cold/data log.0 must be deleted when pinning session drops"
        );
    }

    #[test]
    fn retired_and_abandoned_checkpoint_directories_are_removed() {
        let fixture = Fixture::new();
        let mut store = fixture.open();

        let first = store.checkpoint().unwrap();
        let cat1 = Catalog::read(&store.inner.persistent.as_ref().unwrap().catalog())
            .unwrap()
            .unwrap();
        let g1 = cat1.current;

        let second = store.checkpoint().unwrap();
        let cat2 = Catalog::read(&store.inner.persistent.as_ref().unwrap().catalog())
            .unwrap()
            .unwrap();
        let g2 = cat2.current;

        // Plant orphan directories simulating a prior crashed checkpoint.
        let orphan = Guid::new();
        let component_dirs = [
            fixture.config.root.join("hot/checkpoints"),
            fixture.config.root.join("cold/data/checkpoints"),
            fixture.config.root.join("cold/index/checkpoints"),
        ];
        for root in &component_dirs {
            for kind in ["index-checkpoints", "cpr-checkpoints"] {
                fs::create_dir_all(root.join(kind).join(orphan.to_string())).unwrap();
            }
        }

        // G1 and G2 must both exist after G2.
        for (root, token) in
            component_dirs
                .iter()
                .zip([g1.hot.token, g1.cold.token, g1.index.token])
        {
            for kind in ["index-checkpoints", "cpr-checkpoints"] {
                assert!(root.join(kind).join(token.to_string()).is_dir());
            }
        }

        let third = store.checkpoint().unwrap();
        let cat3 = Catalog::read(&store.inner.persistent.as_ref().unwrap().catalog())
            .unwrap()
            .unwrap();
        let g3 = cat3.current;

        // After G3, G1 and orphan dirs must be removed; G2 and G3 must remain.
        for (root, (t1, t2, t3)) in component_dirs.iter().zip([
            (g1.hot.token, g2.hot.token, g3.hot.token),
            (g1.cold.token, g2.cold.token, g3.cold.token),
            (g1.index.token, g2.index.token, g3.index.token),
        ]) {
            for kind in ["index-checkpoints", "cpr-checkpoints"] {
                assert!(!root.join(kind).join(t1.to_string()).exists());
                assert!(!root.join(kind).join(orphan.to_string()).exists());
                assert!(root.join(kind).join(t2.to_string()).is_dir());
                assert!(root.join(kind).join(t3.to_string()).is_dir());
            }
        }
        drop(store);

        // Recovering current generation G3 (older == false) must preserve both G2
        // and G3 while cleaning any newly planted orphan directories.
        let orphan_after_g3 = Guid::new();
        for root in &component_dirs {
            for kind in ["index-checkpoints", "cpr-checkpoints"] {
                fs::create_dir_all(root.join(kind).join(orphan_after_g3.to_string())).unwrap();
            }
        }
        {
            let mut reopened_current = fixture.open();
            reopened_current.recover(third).unwrap();
            for (root, (t2, t3)) in component_dirs.iter().zip([
                (g2.hot.token, g3.hot.token),
                (g2.cold.token, g3.cold.token),
                (g2.index.token, g3.index.token),
            ]) {
                for kind in ["index-checkpoints", "cpr-checkpoints"] {
                    assert!(
                        !root.join(kind).join(orphan_after_g3.to_string()).exists(),
                        "orphan dir must be removed on recover(current)"
                    );
                    assert!(root.join(kind).join(t2.to_string()).is_dir());
                    assert!(root.join(kind).join(t3.to_string()).is_dir());
                }
            }
        }

        // Recovering older generation G2 must remove abandoned G3 directories.
        let mut reopened = fixture.open();
        assert_eq!(reopened.recover(first), Err(Status::NotFound));
        reopened.recover(second).unwrap();
        for (root, (t2, t3)) in component_dirs.iter().zip([
            (g2.hot.token, g3.hot.token),
            (g2.cold.token, g3.cold.token),
            (g2.index.token, g3.index.token),
        ]) {
            for kind in ["index-checkpoints", "cpr-checkpoints"] {
                assert!(root.join(kind).join(t2.to_string()).is_dir());
                assert!(
                    !root.join(kind).join(t3.to_string()).exists(),
                    "abandoned current checkpoint dir must be removed on recover(older)"
                );
            }
        }
    }

    #[test]
    fn pin_slot_exhaustion_returns_none_and_recovers_after_drop() {
        let fixture = Fixture::new();
        let store = fixture.open();
        let mut sessions = Vec::with_capacity(crate::core::epoch::MAX_SLOTS);
        for _ in 0..crate::core::epoch::MAX_SLOTS {
            sessions.push(
                store
                    .try_start_session()
                    .expect("session within MAX_SLOTS capacity"),
            );
        }
        assert!(
            store.try_start_session().is_none(),
            "129th session must return None without panicking"
        );
        sessions.pop();
        assert!(
            store.try_start_session().is_some(),
            "releasing one session must free a PinSlot"
        );
    }

    #[test]
    fn session_history_bounds_intra_epoch_completed_sessions_by_recency() {
        let mut history = SessionHistory::default();
        let total = MAX_COMPLETED_SESSIONS + 50;
        let guids: Vec<Guid> = (0..total).map(|_| Guid::new()).collect();
        for (i, &guid) in guids.iter().enumerate() {
            history.record(guid, i as u64 + 1);
        }
        let snapshot = history.snapshot_completed();
        assert_eq!(snapshot.len(), MAX_COMPLETED_SESSIONS);
        for &evicted in &guids[..50] {
            assert!(!snapshot.contains_key(&evicted));
        }
        for (offset, &kept) in guids[50..].iter().enumerate() {
            assert_eq!(snapshot.get(&kept), Some(&((50 + offset) as u64 + 1)));
        }

        let seq_before_clear = history.next_seq;
        history.clear_completed();
        assert!(history.completed.is_empty());
        assert!(history.order.is_empty());
        assert_eq!(history.next_seq, seq_before_clear);
    }

    #[test]
    fn session_history_merge_priority_zero_default_and_rollback() {
        // `0` falls back to DEFAULT_MAX_COMPLETED_SESSIONS.
        let default_h = SessionHistory::with_max_completed(0);
        assert_eq!(default_h.max_completed, DEFAULT_MAX_COMPLETED_SESSIONS);

        let mut h = SessionHistory::with_max_completed(3);
        let g_res1 = Guid::new();
        let g_res2 = Guid::new();
        let g_superseded = Guid::new();
        let g_comp1 = Guid::new();
        let g_comp2 = Guid::new();
        let g_active = Guid::new();
        h.resumable.insert(g_res1, 10);
        h.resumable.insert(g_res2, 20);
        h.resumable.insert(g_superseded, 30);
        h.record(g_comp1, 40);
        h.record(g_comp2, 50);

        let snap = h.snapshot_for_checkpoint();
        // Priority: participating (g_active, g_superseded) > newest completed (g_comp2) > older completed (g_comp1) > resumable (g_res1, g_res2).
        let merged = snap.merge([(g_active, 60), (g_superseded, 99)]);
        assert_eq!(merged.sessions.len(), 3);
        assert_eq!(merged.sessions.get(&g_active), Some(&60));
        assert_eq!(merged.sessions.get(&g_superseded), Some(&99));
        assert_eq!(merged.sessions.get(&g_comp2), Some(&50));
        // g_comp1, g_res1, g_res2 were evicted (3 total); g_superseded was superseded, NOT evicted.
        assert_eq!(merged.evicted, 3);

        // Before commit (simulating catalog.write failure): history stays completely untouched.
        assert_eq!(h.evicted_count(), 0);
        assert_eq!(h.resumable.len(), 3);
        assert_eq!(h.completed.len(), 2);

        // After commit: completed cleared, evicted & superseded resumable removed, eviction count updated.
        h.commit_checkpoint(snap.snapshot_seq, &merged, false);
        assert_eq!(h.evicted_count(), 3);
        assert!(h.resumable.is_empty());
        assert!(h.completed.is_empty());
    }

    #[derive(Clone)]
    struct AddRmw {
        key: u64,
        delta: u64,
        done: Rc<Cell<Option<Status>>>,
    }

    impl AddRmw {
        fn new(key: u64, delta: u64) -> Self {
            Self {
                key,
                delta,
                done: Rc::new(Cell::new(None)),
            }
        }
    }

    // SAFETY: The context owns a complete fixed-size key.
    unsafe impl KeyContext<u64> for AddRmw {
        fn key(&self) -> &u64 {
            &self.key
        }
    }

    // SAFETY: Both initialization paths write the complete fixed-size value;
    // in-place updates are declined so disk reads follow the copy path.
    unsafe impl RmwContext<u64, u64> for AddRmw {
        fn rmw_initial(&mut self, slot: ValueSlot<'_, u64>) {
            slot.write(self.delta);
        }

        fn rmw_copy(&mut self, old: &u64, slot: ValueSlot<'_, u64>) {
            slot.write(old + self.delta);
        }

        fn rmw_atomic(&mut self, _: &u64) -> bool {
            false
        }

        fn on_complete(&mut self, status: Status) {
            self.done.set(Some(status));
        }
    }

    #[test]
    fn deferred_truncation_under_pending_rmw_and_read_cache() {
        // Part A: Deferred truncation under PendingRmw on evicted hot/log/log.0.
        let fixture = Fixture::new();
        let store = fixture.open_with_short_segments();
        {
            let mut session = store.try_start_session().unwrap();
            for key in 0..2048u64 {
                assert_eq!(session.upsert(&mut Put(key), key + 1), Status::Ok);
            }
        }
        let hot_seg0 = fixture.config.root.join("hot/log/log.0");
        assert!(hot_seg0.is_file());
        {
            let mut session = store.try_start_session().unwrap();
            let mut rmw = AddRmw::new(0, 100);
            assert_eq!(session.rmw(&mut rmw, 1), Status::Pending);
            let hot_cut = store.hot_compaction_limit();
            assert!(hot_cut.page() > 0);
            assert_eq!(
                store.compact_hot(hot_cut, 2).unwrap().begin_address,
                hot_cut
            );
            assert!(
                hot_seg0.is_file(),
                "hot log.0 must stay alive while PendingRmw holds pin"
            );
            assert!(session.complete_pending(true));
            assert_eq!(rmw.done.take(), Some(Status::Ok));
            assert!(
                !hot_seg0.exists(),
                "hot log.0 must be deleted once PendingRmw drains"
            );
            assert_eq!(read_key(&mut session, 0, 2), 100);
        }
        drop(store);

        // Part B: Short-segment #8 + #9 interaction (hot_read_cache + pending cold read + compact_cold).
        let mut rc_fixture = Fixture::new();
        rc_fixture.config.hot_read_cache = Some(ReadCacheConfig {
            pre_allocate: false,
            log: rc_fixture.config.hot_log,
        });
        let mut rc_store = rc_fixture.open();
        let hot_dir = rc_fixture.config.root.join("hot");
        let hot_dev = FileDevice::open_with(hot_dir.join("log"), 12, 2, false).unwrap();
        rc_store.core_mut().hot = FasterKv::with_device(
            StoreConfig {
                checkpoint_dir: Some(hot_dir.join("checkpoints")),
                index_buckets: rc_fixture.config.hot_index_buckets,
                log: rc_fixture.config.hot_log,
                read_cache: rc_fixture.config.hot_read_cache,
                ..StoreConfig::default()
            },
            Arc::new(hot_dev),
        );
        rc_store.core_mut().cold = ColdStore::open_with_segment_bits(
            &rc_fixture.config.root.join("cold"),
            rc_fixture.config.cold_index_buckets,
            rc_fixture.config.cold_index_log,
            rc_fixture.config.cold_log,
            12,
        )
        .unwrap();

        for round in 0..3u64 {
            let base = round * 2048;
            {
                let mut session = rc_store.try_start_session().unwrap();
                for key in base..base + 2048 {
                    assert_eq!(session.upsert(&mut Put(key), key + 1), Status::Ok);
                }
            }
            let cut = rc_store.hot_compaction_limit();
            if cut > rc_store.inner.hot.begin_address() {
                let _ = rc_store.compact_hot(cut, 2).unwrap();
            }
        }
        let cold_seg0 = rc_fixture.config.root.join("cold/data/log/log.0");
        assert!(cold_seg0.is_file());
        {
            let mut session = rc_store.try_start_session().unwrap();
            let mut pending = Get::new(0);
            assert_eq!(session.read(&mut pending, 1), Status::Pending);
            let cold_cut = rc_store.cold_compaction_limit();
            assert!(cold_cut.page() > 0);
            assert_eq!(
                rc_store.compact_cold(cold_cut, 2).unwrap().begin_address,
                cold_cut
            );
            assert!(
                cold_seg0.is_file(),
                "cold/data log.0 must stay alive while cached cold read is pending"
            );
            assert!(session.complete_pending(true));
            assert_eq!(pending.done.take(), Some((Status::Ok, 0)));
            assert!(
                !cold_seg0.exists(),
                "cold/data log.0 must be deleted once cached cold read drains"
            );
            // The completed cold read populated hot_read_cache, so the next read hits synchronously.
            let mut cached = Get::new(0);
            assert_eq!(session.read(&mut cached, 2), Status::Ok);
            assert_eq!(cached.value, 0);
        }
    }

    #[test]
    fn f2_open_wires_pre_allocate_to_all_logs() {
        let log = LogConfig {
            page_bits: 12,
            memory_pages: 8,
            mutable_fraction: 0.5,
        };
        let lazy_root = std::env::temp_dir().join(format!("raster-f2-lazy-{}", Guid::new()));
        let lazy = F2Kv::<u64, u64>::open(F2Config {
            hot_index_buckets: 16,
            cold_index_buckets: 16,
            hot_log: log,
            cold_log: log,
            cold_index_log: log,
            hot_pre_allocate: false,
            cold_pre_allocate: false,
            cold_index_pre_allocate: false,
            hot_read_cache: Some(ReadCacheConfig {
                pre_allocate: false,
                log,
            }),
            ..F2Config::new(&lazy_root)
        })
        .unwrap();
        assert_eq!(lazy.inner.hot.log_allocated_frames(), 2);
        assert_eq!(
            lazy.inner
                .hot
                .inner
                .read_cache
                .as_ref()
                .unwrap()
                .log
                .allocated_frames(),
            2
        );
        assert_eq!(lazy.inner.cold.data_store().log_allocated_frames(), 2);
        assert_eq!(lazy.inner.cold.cold_index().log().allocated_frames(), 2);
        drop(lazy);
        let _ = fs::remove_dir_all(&lazy_root);

        let eager_root = std::env::temp_dir().join(format!("raster-f2-eager-{}", Guid::new()));
        let eager = F2Kv::<u64, u64>::open(F2Config {
            hot_index_buckets: 16,
            cold_index_buckets: 16,
            hot_log: log,
            cold_log: log,
            cold_index_log: log,
            hot_pre_allocate: true,
            cold_pre_allocate: true,
            cold_index_pre_allocate: true,
            hot_read_cache: Some(ReadCacheConfig {
                pre_allocate: true,
                log,
            }),
            ..F2Config::new(&eager_root)
        })
        .unwrap();
        assert_eq!(eager.inner.hot.log_allocated_frames(), 8);
        assert_eq!(
            eager
                .inner
                .hot
                .inner
                .read_cache
                .as_ref()
                .unwrap()
                .log
                .allocated_frames(),
            8
        );
        assert_eq!(eager.inner.cold.data_store().log_allocated_frames(), 8);
        assert_eq!(eager.inner.cold.cold_index().log().allocated_frames(), 8);
        drop(eager);
        let _ = fs::remove_dir_all(&eager_root);
    }

    #[test]
    fn concurrent_f2_routed_rmw_and_checkpoint_across_4096_and_8191() {
        use crate::core::kv::{KeyContext, ReadContext, RmwContext, UpsertContext, ValueSlot};
        use crate::core::state::SystemState;
        use std::cell::Cell;
        use std::rc::Rc;
        use std::sync::atomic::{AtomicU64, Ordering};

        #[derive(Clone)]
        struct Counter {
            key: u64,
            delta: u64,
            out: Rc<Cell<Option<(Status, u64)>>>,
        }
        // SAFETY: fixed-size u64 key.
        unsafe impl KeyContext<u64> for Counter {
            fn key(&self) -> &u64 {
                &self.key
            }
        }
        impl ReadContext<u64, AtomicU64> for Counter {
            fn get(&mut self, value: &AtomicU64) {
                self.delta = value.load(Ordering::Relaxed);
            }
            fn on_complete(&mut self, status: Status) {
                self.out.set(Some((status, self.delta)));
            }
        }
        // SAFETY: fixed-size AtomicU64 value.
        unsafe impl UpsertContext<u64, AtomicU64> for Counter {
            fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
                slot.write(AtomicU64::new(self.delta));
            }
            fn put_atomic(&mut self, value: &AtomicU64) -> bool {
                value.store(self.delta, Ordering::Relaxed);
                true
            }
        }
        // SAFETY: fixed-size AtomicU64 value with atomic fetch_add.
        unsafe impl RmwContext<u64, AtomicU64> for Counter {
            fn rmw_initial(&mut self, slot: ValueSlot<'_, AtomicU64>) {
                slot.write(AtomicU64::new(self.delta));
            }
            fn rmw_copy(&mut self, old: &AtomicU64, slot: ValueSlot<'_, AtomicU64>) {
                slot.write(AtomicU64::new(old.load(Ordering::Relaxed) + self.delta));
            }
            fn rmw_atomic(&mut self, value: &AtomicU64) -> bool {
                value.fetch_add(self.delta, Ordering::Relaxed);
                true
            }
            fn on_complete(&mut self, status: Status) {
                self.out.set(Some((status, self.delta)));
            }
        }

        let log = LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        };
        for base_version in [4096u32, 8191u32] {
            let root =
                std::env::temp_dir().join(format!("raster-f2-wrap-{base_version}-{}", Guid::new()));
            let cfg = || F2Config {
                hot_index_buckets: 64,
                cold_index_buckets: 64,
                hot_log: log,
                cold_log: log,
                cold_index_log: log,
                ..F2Config::new(&root)
            };
            let store = F2Kv::<u64, AtomicU64>::open(cfg()).unwrap();
            // Populate enough records to spill to cold store via compact_hot.
            {
                let mut s = store.start_session();
                for k in 1..=1200u64 {
                    let mut op = Counter {
                        key: k,
                        delta: 10,
                        out: Rc::default(),
                    };
                    assert_eq!(s.upsert(&mut op, k), Status::Ok);
                    if k % 64 == 0 {
                        s.refresh();
                    }
                }
                s.complete_pending(true);
            }
            store.wait_for_flushes().unwrap();
            let limit = store.hot_compaction_limit();
            assert!(limit > Address::new(0, crate::core::hlog::FIRST_VALID_OFFSET));
            let compacted = store.compact_hot(limit, 1).unwrap();
            assert_eq!(compacted.begin_address, limit);

            // Jump hot store version past 4096 / 8191 and run concurrent routed F2 RMWs
            // against cold-resident keys across two consecutive concurrent checkpoints.
            store
                .inner
                .hot
                .inner
                .state
                .store(SystemState::rest(base_version));
            let mut token = Guid(0);
            for step in 0..2u32 {
                let mut s = store.start_session();
                token = store.checkpoint_async(false, None).unwrap();
                for k in 1..=32u64 {
                    let mut op = Counter {
                        key: k,
                        delta: 1,
                        out: Rc::default(),
                    };
                    let st = s.rmw(&mut op, (step as u64) * 100 + k);
                    assert!(matches!(st, Status::Ok | Status::Pending));
                    s.complete_pending(false);
                }
                while store.checkpoint_phase() != F2CheckpointPhase::Rest {
                    s.complete_pending(false);
                    std::thread::yield_now();
                }
                s.complete_pending(true);
                assert_eq!(
                    store.inner.hot.system_state().version,
                    base_version.wrapping_add(step + 1)
                );
            }
            drop(store);

            let mut reopened = F2Kv::<u64, AtomicU64>::open(cfg()).unwrap();
            let _sessions = reopened.recover(token).unwrap();
            assert_eq!(
                reopened.inner.hot.system_state().version,
                base_version.wrapping_add(2)
            );
            let mut s = reopened.start_session();
            for k in 1..=32u64 {
                let mut op = Counter {
                    key: k,
                    delta: 0,
                    out: Rc::default(),
                };
                let st = s.read(&mut op, k);
                let val = if st == Status::Pending {
                    assert!(s.complete_pending(true));
                    let (cst, v) = op.out.get().unwrap();
                    assert_eq!(cst, Status::Ok);
                    v
                } else {
                    assert_eq!(st, Status::Ok);
                    op.delta
                };
                assert!(
                    (11..=12).contains(&val),
                    "base={base_version} key={k} unexpected recovered value {val}"
                );
            }
            drop(s);
            drop(reopened);
            let _ = fs::remove_dir_all(&root);
        }
    }
}
