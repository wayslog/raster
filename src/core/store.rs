//! Store and internal operations (FASTER `faster.h`).
use super::address::{Address, AtomicAddress};
use super::checkpoint::CheckpointDirs;
use super::checkpoint_locks::CheckpointLocks;
use super::cpr::CprRun;
use super::epoch::{LightEpoch, SlotId};
use super::hlog::{Allocation, HybridLog, LogConfig};
use super::index::{HashIndex, IndexStats};
use super::kv::{DeleteContext, Key, KeyContext, ReadContext, RmwContext, UpsertContext, Value};
use super::record::{Layout, Record, RecordInfo, ReservationGuard};
use super::session::Session;
use super::state::{
    AtomicSystemState, Phase, SystemState, is_next_record_version, record_matches_version,
};
use std::marker::PhantomData;
use std::sync::Arc;
use std::sync::atomic::AtomicPtr;

#[must_use]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Ok,
    Pending,
    NotFound,
    Aborted,
    OutOfMemory,
    IoError,
    Corruption,
    InvalidArgument,
}

#[derive(Clone, Debug)]
pub struct StoreConfig {
    pub index_buckets: u64,
    /// Device path used by open; new and with_device retain explicit device selection.
    pub filepath: Option<std::path::PathBuf>,
    /// When true, allocate and zero all log frames upfront; when false,
    /// allocate pages 0 and 1 initially and remaining frames lazily on demand.
    pub pre_allocate: bool,
    /// Enable unbuffered direct I/O (`O_DIRECT` on Linux, `FILE_FLAG_NO_BUFFERING` on Windows) when opening `FileDevice`.
    pub direct: bool,
    /// log2 of segment file size in bytes when opening `FileDevice` (range `9..=62`).
    pub segment_bits: u32,
    /// Number of I/O worker threads for `FileDevice` (range `1..=256`).
    pub io_threads: usize,
    /// Asynchronous I/O backend when opening a file-backed device. Default: `IoBackend::ThreadPool`.
    pub io_backend: super::device::IoBackend,
    /// Maximum concurrent in-flight async reads per store (`0` disables throttling).
    pub max_pending_ios: usize,
    /// Maximum open segment file descriptors retained per device (`0` uses [`super::device::DEFAULT_MAX_OPEN_SEGMENTS`]).
    pub max_open_segments: usize,
    /// Maximum concurrent user session slots (`0` uses [`super::epoch::MAX_SLOTS`], max [`super::epoch::MAX_CONFIGURABLE_SLOTS`]).
    pub max_sessions: usize,
    pub read_cache: Option<super::read_cache::ReadCacheConfig>,
    /// Optional background compaction policy. When `Some`, background compaction
    /// starts automatically on `open` / `with_device` and stops cleanly on `Drop`.
    pub auto_compaction: Option<super::auto_compact::AutoCompactionConfig>,
    /// Zero disables write-side assistance; otherwise writers help active compaction at this budget.
    pub log_size_budget: u64,
    /// Every complete record must fit in one log page; larger records panic.
    pub log: LogConfig,
    /// Root directory for checkpoints; required to checkpoint or recover.
    pub checkpoint_dir: Option<std::path::PathBuf>,
}

impl Default for StoreConfig {
    fn default() -> Self {
        Self {
            index_buckets: 1 << 20,
            filepath: None,
            pre_allocate: false,
            direct: false,
            segment_bits: 30,
            io_threads: 8,
            io_backend: super::device::IoBackend::ThreadPool,
            max_pending_ios: super::device::DEFAULT_MAX_PENDING_IOS,
            max_open_segments: super::device::DEFAULT_MAX_OPEN_SEGMENTS,
            max_sessions: super::epoch::MAX_SLOTS,
            read_cache: None,
            auto_compaction: None,
            log_size_budget: 0,
            log: LogConfig::default(),
            checkpoint_dir: None,
        }
    }
}

/// Callback invoked at the end of [`Session::refresh`] (FASTER `SetRefreshCallback`).
///
/// The callback runs outside internal store locks. Callers must not start and
/// refresh another session on the same store inside this callback.
pub type RefreshCallback = Arc<dyn Fn() + Send + Sync>;

/// Shared core state of a `FasterKv` store, held in an `Arc` so store-owned
/// background compaction can reference it via `Weak` without `Arc` cycles or
/// pinning the outer handle.
pub(crate) struct FasterKvCore<K: Key, V: Value> {
    // Declared before `epoch` so the log drops while pending actions are inert.
    pub(crate) hlog: HybridLog,
    /// Boxed so that a store without a read cache keeps its hot fields packed.
    pub(crate) read_cache: Option<Box<super::read_cache::ReadCache>>,
    pub(crate) index: HashIndex,
    pub(crate) epoch: Arc<LightEpoch>,
    pub(crate) state: AtomicSystemState,
    /// Allocated while a checkpoint runs; freed by an epoch action at REST.
    pub(crate) checkpoint_locks: AtomicPtr<CheckpointLocks>,
    pub(crate) cpr: std::sync::Mutex<CprRun>,
    pub(crate) gc: std::sync::Mutex<super::gc::GcRun>,
    pub(crate) grow: std::sync::Mutex<super::grow::GrowRun>,
    /// Number of begin-address shifts; pending reads retry if it changes.
    pub(crate) truncations: std::sync::atomic::AtomicU64,
    pub(crate) dirs: Option<CheckpointDirs>,
    /// Serializes checkpoint directory creation, failure cleanup, and pruning
    /// (lock order: `checkpoint_dir_gate -> cpr`; never touched on hot path).
    pub(crate) checkpoint_dir_gate: std::sync::Mutex<()>,
    /// Persisted serial numbers of recovered sessions, by session GUID.
    pub(crate) continue_tokens: std::sync::Mutex<std::collections::HashMap<super::guid::Guid, u64>>,
    pub(crate) maintenance: Box<super::maintenance::Maintenance>,
    /// Active session GUIDs; touched only on session start and drop (never hot path).
    pub(crate) active_guids: std::sync::Mutex<std::collections::HashSet<super::guid::Guid>>,
    /// Strict leaf `(seq, Condvar)` woken when the store returns to `Phase::Rest`
    /// or releases a session slot/GUID. Never held across any other lock.
    pub(crate) admission_wait: (std::sync::Mutex<u64>, std::sync::Condvar),
    /// Count of active automatic background compaction cycles in progress.
    pub(crate) compaction_scheduled: std::sync::atomic::AtomicUsize,
    /// Highest configured auto-compaction budget (for `hlog_max_size_reached` without
    /// altering `maintenance.budget` or `Session::plain`).
    pub(crate) auto_compaction_budget: std::sync::atomic::AtomicU64,
    /// Current number of in-flight async read operations across all sessions.
    pub(crate) pending_ios: Arc<std::sync::atomic::AtomicUsize>,
    /// Maximum allowed concurrent pending async reads (`0` disables throttling).
    pub(crate) max_pending_ios: usize,
    /// Log tail captured when the active CPR log checkpoint started (`Rest(v)`).
    /// Records below this address are guaranteed `<= v`; records at or above it
    /// can only carry version `v` or `v + 1`.
    pub(crate) cpr_start_tail: AtomicAddress,
    /// Set once `WaitFlush -> PersistenceCallback` finishes syncing the hybrid
    /// log device and writing `cpr-checkpoints/<token>/info.dat`.
    pub(crate) cpr_log_committed: std::sync::atomic::AtomicBool,
    /// Fast-path flag indicating whether `refresh_callback` is installed.
    pub(crate) has_refresh_callback: std::sync::atomic::AtomicBool,
    /// Optional callback invoked at the end of `Session::refresh()`.
    refresh_callback: std::sync::Mutex<Option<RefreshCallback>>,
    #[cfg(feature = "stats")]
    pub(crate) stats: Box<super::stats::StoreStatsCounters>,
    _types: PhantomData<Types<K, V>>,
}

/// Concurrent hybrid-log key-value store.
///
/// Internal hybrid-log boundary atomics and low-level allocation/truncation
/// primitives are sealed from external safe code:
///
/// ```compile_fail
/// use raster::core::{Address, FasterKv, StoreConfig};
/// let store = FasterKv::<u64, u64>::new(StoreConfig::default());
/// store.hlog.head.store(Address::new(0, 0));
/// ```
///
/// ```compile_fail
/// use raster::core::{Address, FasterKv, StoreConfig};
/// let store = FasterKv::<u64, u64>::new(StoreConfig::default());
/// store.hlog.safe_head.store(Address::MAX);
/// ```
///
/// ```compile_fail
/// use raster::core::{Address, FasterKv, StoreConfig};
/// let store = FasterKv::<u64, u64>::new(StoreConfig::default());
/// store.hlog.read_only.store(Address::new(0, 64));
/// ```
///
/// ```compile_fail
/// use raster::core::{Address, FasterKv, StoreConfig};
/// let store = FasterKv::<u64, u64>::new(StoreConfig::default());
/// store.hlog.flushed_until.store(Address::MAX);
/// ```
///
/// ```compile_fail
/// use raster::core::{Address, FasterKv, StoreConfig};
/// let store = FasterKv::<u64, u64>::new(StoreConfig::default());
/// store.hlog.truncate(Address::new(1, 0), Box::new(|_| {}));
/// ```
pub struct FasterKv<K: Key, V: Value> {
    pub(crate) inner: Arc<FasterKvCore<K, V>>,
    background: std::sync::Mutex<Option<super::auto_compact::AutoCompaction>>,
    pub(crate) auto_compaction_config: Option<super::auto_compact::AutoCompactionConfig>,
}

impl<K: Key, V: Value> Drop for FasterKv<K, V> {
    fn drop(&mut self) {
        // Stop and join any store-owned background compaction thread before
        // `self.inner` drops so the worker never outlives the store or device.
        self.stop_background_compaction();
    }
}

/// Keeps the store `Send + Sync` regardless of `K` and `V` auto traits.
type Types<K, V> = fn(K, V) -> (K, V);

/// Outcome of an internal attempt that may need to be re-run.
enum Attempt {
    Done(Status),
    Retry,
    /// Read from the device: address, observed entry, old lock marked.
    Disk(Address, Address, bool),
    /// Retry after refresh; the flag says whether the old lock is marked.
    RetryLater(bool),
    /// CPR shift detected: the session must move to v+1 and retry.
    Shift,
}

/// Result of an operation that may need a record read from the device.
pub(crate) enum Outcome {
    Done(Status),
    /// Read the record at `address`; `observed` is the index entry seen.
    Disk {
        address: Address,
        observed: Address,
        /// The request holds the old-side checkpoint lock for its key.
        marked: bool,
    },
    /// Retry after the session refreshes (fuzzy region or CPR lock conflict).
    RetryLater {
        marked: bool,
    },
    /// CPR shift detected: refresh into version v+1 and retry.
    Shift,
}

impl<K: Key, V: Value> FasterKv<K, V> {
    /// Installs or clears a callback invoked at the end of [`Session::refresh`]
    /// (FASTER `SetRefreshCallback`).
    ///
    /// Passing `None` clears the callback and restores the single-atomic-load
    /// skip path. The callback is invoked outside internal store locks, so it
    /// may safely clear itself via `store.set_refresh_callback(None)`, but it
    /// must not start and refresh another session on the same store.
    pub fn set_refresh_callback(&self, callback: Option<RefreshCallback>) {
        let prev = {
            let mut guard = self
                .inner
                .refresh_callback
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let is_some = callback.is_some();
            let prev = std::mem::replace(&mut *guard, callback);
            self.inner
                .has_refresh_callback
                .store(is_some, std::sync::atomic::Ordering::Release);
            prev
        };
        drop(prev);
    }

    /// Current logical begin address of the hybrid log.
    #[inline]
    pub fn begin_address(&self) -> Address {
        self.inner.hlog.begin.load()
    }

    /// Current logical head address (start of the in-memory region).
    #[inline]
    pub fn head_address(&self) -> Address {
        self.inner.hlog.head.load()
    }

    /// Epoch-safe head address below which all frames have been reclaimed.
    #[inline]
    pub fn safe_head_address(&self) -> Address {
        self.inner.hlog.safe_head()
    }

    /// Current read-only boundary address (start of the mutable region).
    #[inline]
    pub fn read_only_address(&self) -> Address {
        self.inner.hlog.read_only.load()
    }

    /// Epoch-safe read-only boundary address (immutable for all sessions).
    #[inline]
    pub fn safe_read_only_address(&self) -> Address {
        self.inner.hlog.safe_read_only()
    }

    /// Highest address flushed durably to the backing device.
    #[inline]
    pub fn flushed_until_address(&self) -> Address {
        self.inner.hlog.flushed_until()
    }

    /// Current logical tail address of the hybrid log.
    #[inline]
    pub fn tail_address(&self) -> Address {
        self.inner.hlog.tail()
    }

    /// Configured hybrid-log page size in bytes.
    #[inline]
    pub fn log_page_size(&self) -> u64 {
        self.inner.hlog.page_size()
    }

    /// Total number of in-memory hybrid-log page frame slots.
    #[inline]
    pub fn log_frames(&self) -> u64 {
        self.inner.hlog.frames()
    }

    /// Number of hybrid-log frames currently backed by allocated memory.
    #[inline]
    pub fn log_allocated_frames(&self) -> u64 {
        self.inner.hlog.allocated_frames()
    }

    /// Byte offset of `address` on the backing log device.
    #[inline]
    pub fn log_device_offset(&self, address: Address) -> u64 {
        self.inner.hlog.device_offset(address)
    }

    /// Whether a hybrid-log flush write has failed.
    #[inline]
    pub fn flush_failed(&self) -> bool {
        self.inner.hlog.flush_failed()
    }

    /// Monotonically advances the read-only boundary to `address` and schedules
    /// an epoch-safe flush of the newly read-only range.
    ///
    /// Pass a valid record boundary (such as [`Self::tail_address`] or a page
    /// boundary) when pairing this call with compaction, GC, or log scanning.
    ///
    /// # Panics
    /// Panics if `address` is outside the configured page geometry, carries a
    /// read-cache tag, or exceeds [`Self::tail_address`].
    pub fn shift_read_only_to(&self, address: Address) {
        self.inner.hlog.shift_read_only_to(address);
    }

    /// Active user sessions; internal scanner helpers are excluded.
    pub fn num_active_sessions(&self) -> usize {
        self.inner.num_active_sessions()
    }

    /// Number of asynchronous read I/Os currently in flight on this store.
    pub fn pending_ios(&self) -> usize {
        self.inner.pending_ios()
    }

    /// Waits for all already-initiated read-only page flushes to reach the
    /// backing device.
    ///
    /// Callers must not hold an unrefreshed session that blocks epoch
    /// advancement, or `safe_read_only` will not advance past newly marked
    /// read-only pages.
    pub fn wait_for_flushes(&self) -> Result<(), Status> {
        let target = self.inner.hlog.read_only.load();
        loop {
            if self.inner.hlog.flush_failed() {
                return Err(Status::IoError);
            }
            if self.inner.hlog.safe_read_only() < target {
                self.inner.epoch.bump_current_epoch();
            }
            if self.inner.hlog.flushed_until() >= target {
                return Ok(());
            }
            self.inner.hlog.try_complete_device();
            std::thread::yield_now();
        }
    }

    /// Histogram: chain-head entries per primary bucket, including overflow.
    /// This is a concurrent snapshot of entries, not a count of live keys.
    /// Returns OutOfMemory when no helper epoch slot is available.
    pub fn index_distribution(&self) -> Result<std::collections::BTreeMap<usize, usize>, Status> {
        self.inner.index_distribution()
    }

    /// Number of overflow buckets currently linked into the hash index.
    /// Returns OutOfMemory when no helper epoch slot is available.
    pub fn index_overflow_buckets(&self) -> Result<u64, Status> {
        self.inner.index_overflow_buckets()
    }

    /// Point-in-time structural and reclamation counters for the hash index.
    /// Returns OutOfMemory when no helper epoch slot is available.
    pub fn index_stats(&self) -> Result<IndexStats, Status> {
        self.inner.index_stats()
    }

    #[cfg(feature = "stats")]
    pub fn enable_stats_collection(&self) {
        self.inner.enable_stats_collection();
    }

    #[cfg(feature = "stats")]
    pub fn disable_stats_collection(&self) {
        self.inner.disable_stats_collection();
    }

    #[cfg(feature = "stats")]
    pub fn stats_collection_enabled(&self) -> bool {
        self.inner.stats_collection_enabled()
    }

    #[cfg(feature = "stats")]
    pub fn stats(&self) -> super::stats::StoreStats {
        self.inner.store_stats()
    }

    #[cfg(feature = "stats")]
    pub fn reset_stats(&self) {
        self.inner.reset_stats();
    }

    #[cfg(feature = "stats")]
    pub fn print_stats(&self) {
        let _ = self.write_stats(&mut std::io::stderr().lock());
    }

    #[cfg(feature = "stats")]
    pub fn write_stats(&self, w: &mut (impl std::io::Write + ?Sized)) -> std::io::Result<()> {
        write!(w, "{}", self.stats())
    }

    #[cfg(feature = "stats")]
    pub fn read_cache_stats(&self) -> Option<super::stats::ReadCacheStats> {
        self.inner.read_cache_stats()
    }

    #[cfg(feature = "stats")]
    pub fn hash_index_op_stats(&self) -> super::stats::HashIndexOpStats {
        self.inner.hash_index_op_stats()
    }

    #[cfg(feature = "stats")]
    pub fn io_stats(&self) -> Option<super::stats::IoStats> {
        self.inner.io_stats()
    }

    /// Opens local storage for a configured filepath, or a memory-only store
    /// for an empty path. When `config.auto_compaction` is `Some`, starts
    /// background compaction automatically and stops it cleanly on `Drop`.
    pub fn open(config: StoreConfig) -> std::io::Result<Self> {
        if !config.index_buckets.is_power_of_two() || config.index_buckets > i32::MAX as u64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "index_buckets must be a power of two in 1..=i32::MAX",
            ));
        }
        if config.max_sessions > super::epoch::MAX_CONFIGURABLE_SLOTS {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!(
                    "max_sessions ({}) exceeds maximum {}",
                    config.max_sessions,
                    super::epoch::MAX_CONFIGURABLE_SLOTS
                ),
            ));
        }
        config.log.validate()?;
        if let Some(ref cache) = config.read_cache {
            cache.log.validate()?;
        }
        super::device::validate_device_params(config.segment_bits, config.io_threads)?;
        if let Some(compaction) = config.auto_compaction {
            compaction.validate()?;
        }
        let device: Arc<dyn super::device::Device> = match config.filepath.as_ref() {
            Some(path) => super::device::open_device(
                path,
                super::device::DeviceOptions {
                    pre_allocate: config.pre_allocate,
                    direct: config.direct,
                    segment_bits: config.segment_bits,
                    io_threads: config.io_threads,
                    io_backend: config.io_backend,
                    max_pending_ios: config.max_pending_ios,
                    max_open_segments: config.max_open_segments,
                },
            )?,
            None => Arc::new(super::device::NullDevice),
        };
        Ok(Self::with_device(config, device))
    }

    /// Prunes retired checkpoint directories under `checkpoint_dir`, keeping
    /// every token listed in `keep` as well as any currently in-flight
    /// checkpoint. Returns the number of unique checkpoint tokens removed, or
    /// `Ok(0)` for memory-only stores without a `checkpoint_dir`.
    pub fn prune_checkpoints_except(&self, keep: &[super::guid::Guid]) -> std::io::Result<usize> {
        self.inner.prune_checkpoints_except(keep)
    }

    /// Captures a read-only diagnostic snapshot of epoch lag and slot usage.
    /// Protected slots with `current_epoch - local_epoch >= min_lag` appear in
    /// `lagging_sessions`.
    pub fn epoch_diagnostics(&self, min_lag: u64) -> super::epoch::EpochDiagnostics {
        self.inner.epoch.diagnostics(min_lag)
    }

    /// Returns GUIDs of active user sessions that have not yet finished the
    /// current non-`Rest` state-machine phase (empty when in `Phase::Rest`).
    pub fn pending_phase_sessions(&self) -> Vec<super::guid::Guid> {
        let state = self.inner.state.load();
        if state.phase == Phase::Rest {
            return Vec::new();
        }
        self.inner.epoch.pending_phase_guids(state.phase as u8)
    }

    /// Non-panicking session admission that waits up to `timeout` for transient
    /// checkpoints, GC, index growth, or full user slots to clear.
    ///
    /// Returns `Err(Status::Aborted)` if recovery is active or a state-machine
    /// action remains active at timeout, or `Err(Status::OutOfMemory)` if user
    /// session slots remain full at timeout.
    pub fn try_start_session_timeout(
        &self,
        timeout: std::time::Duration,
    ) -> Result<super::session::Session<'_, K, V>, Status> {
        self.try_start_session_with_guid_timeout(super::guid::Guid::new(), timeout)
    }

    /// Non-panicking session admission for an explicit `guid`, waiting up to
    /// `timeout` for transient checkpoints/GC/Grow or full slots. Immediately
    /// returns `Err(Status::Aborted)` if `guid` is already active or recovery is
    /// in progress.
    pub fn try_start_session_with_guid_timeout(
        &self,
        guid: super::guid::Guid,
        timeout: std::time::Duration,
    ) -> Result<super::session::Session<'_, K, V>, Status> {
        super::session::Session::try_new_timeout(&self.inner, guid, 0, timeout)
    }

    pub fn new(config: StoreConfig) -> Self {
        Self::with_device(config, Arc::new(super::device::NullDevice))
    }

    pub fn with_device(config: StoreConfig, device: Arc<dyn super::device::Device>) -> Self {
        let read_cache = config.read_cache;
        Self::with_options(config, device, read_cache)
    }

    /// A store that caches records read from the device in memory.
    pub fn with_read_cache(
        config: StoreConfig,
        device: Arc<dyn super::device::Device>,
        read_cache: super::read_cache::ReadCacheConfig,
    ) -> Self {
        Self::with_options(config, device, Some(read_cache))
    }

    fn with_options(
        config: StoreConfig,
        device: Arc<dyn super::device::Device>,
        read_cache: Option<super::read_cache::ReadCacheConfig>,
    ) -> Self {
        let () = Layout::<K, V>::ALIGN_OK;
        if let Some(policy) = config.auto_compaction {
            policy
                .validate()
                .expect("invalid auto compaction configuration");
        }
        let epoch = Arc::new(LightEpoch::with_user_slots(config.max_sessions));
        let auto_compaction_config = config.auto_compaction;
        let auto_budget = auto_compaction_config.map_or(0, |c| c.log_size_budget);
        let record_align = Layout::<K, V>::RECORD_ALIGN as u64;
        let inner = Arc::new(FasterKvCore {
            hlog: HybridLog::with_alignment(
                config.log,
                config.pre_allocate,
                record_align,
                epoch.clone(),
                device,
            ),
            read_cache: read_cache.map(|config| {
                Box::new(super::read_cache::ReadCache::new(
                    config,
                    record_align,
                    epoch.clone(),
                ))
            }),
            index: HashIndex::new(config.index_buckets),
            epoch,
            state: AtomicSystemState::new(SystemState::rest(1)),
            checkpoint_locks: AtomicPtr::new(std::ptr::null_mut()),
            cpr: Default::default(),
            gc: Default::default(),
            grow: Default::default(),
            truncations: Default::default(),
            dirs: config.checkpoint_dir.map(|root| CheckpointDirs { root }),
            checkpoint_dir_gate: std::sync::Mutex::new(()),
            continue_tokens: Default::default(),
            maintenance: Box::new(super::maintenance::Maintenance::new(config.log_size_budget)),
            active_guids: Default::default(),
            admission_wait: (std::sync::Mutex::new(0), std::sync::Condvar::new()),
            compaction_scheduled: Default::default(),
            auto_compaction_budget: std::sync::atomic::AtomicU64::new(auto_budget),
            pending_ios: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
            max_pending_ios: config.max_pending_ios,
            cpr_start_tail: AtomicAddress::new(Address::new(0, super::hlog::FIRST_VALID_OFFSET)),
            cpr_log_committed: std::sync::atomic::AtomicBool::new(false),
            has_refresh_callback: std::sync::atomic::AtomicBool::new(false),
            refresh_callback: std::sync::Mutex::new(None),
            #[cfg(feature = "stats")]
            stats: Box::default(),
            _types: PhantomData,
        });
        let store = Self {
            inner,
            background: std::sync::Mutex::new(None),
            auto_compaction_config,
        };
        if auto_compaction_config.is_some() {
            store.start_background_compaction();
        }
        store
    }

    pub(crate) fn start_background_compaction(&self) {
        let Some(policy) = self.auto_compaction_config else {
            return;
        };
        let mut guard = self.background.lock().unwrap_or_else(|e| e.into_inner());
        if guard.is_some() {
            return;
        }
        let weak = Arc::downgrade(&self.inner);
        *guard = Some(super::auto_compact::AutoCompaction::spawn(
            policy.check_interval,
            move || {
                if let Some(core) = weak.upgrade() {
                    core.auto_compact_once(&policy);
                }
            },
        ));
    }

    /// Stops and joins any store-owned background compaction worker, releasing
    /// the `background` mutex before blocking on `join()`.
    pub(crate) fn stop_background_compaction(&self) -> bool {
        let worker = self
            .background
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take();
        let was_running = worker.is_some();
        drop(worker);
        was_running
    }

    pub(crate) fn core_mut(&mut self) -> &mut FasterKvCore<K, V> {
        self.stop_background_compaction();
        Arc::get_mut(&mut self.inner)
            .expect("exclusive FasterKvCore after stopping background compaction")
    }

    pub(crate) fn recovery_ready(&mut self) -> bool {
        self.core_mut().hlog.recovery_ready()
    }

    /// Starts a session; panics if not in REST or all epoch slots are in use.
    pub fn start_session(&self) -> Session<'_, K, V> {
        self.inner.start_session()
    }

    /// Starts a session with a caller-supplied GUID; panics if not in REST,
    /// all epoch slots are in use, or `guid` is already active.
    pub fn start_session_with_guid(&self, guid: super::guid::Guid) -> Session<'_, K, V> {
        self.inner.start_session_with_guid(guid)
    }

    /// Starts a session unless an action is running or all epoch slots are used.
    pub fn try_start_session(&self) -> Option<Session<'_, K, V>> {
        self.inner.try_start_session()
    }

    /// Starts a session with a caller-supplied GUID, returning `None` if an
    /// action is running, all epoch slots are used, or `guid` is already active.
    pub fn try_start_session_with_guid(
        &self,
        guid: super::guid::Guid,
    ) -> Option<Session<'_, K, V>> {
        self.inner.try_start_session_with_guid(guid)
    }
}

impl<K: Key, V: Value> FasterKvCore<K, V> {
    pub(crate) fn num_active_sessions(&self) -> usize {
        self.epoch.num_active_sessions()
    }

    pub(crate) fn pending_ios(&self) -> usize {
        self.pending_ios.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn index_distribution(
        &self,
    ) -> Result<std::collections::BTreeMap<usize, usize>, Status> {
        let slot = self.epoch.reserve_helper().ok_or(Status::OutOfMemory)?;
        self.epoch.protect_and_drain(&slot);
        let distribution = self.index.table().distribution();
        self.epoch.release(slot);
        Ok(distribution)
    }

    pub(crate) fn index_overflow_buckets(&self) -> Result<u64, Status> {
        let slot = self.epoch.reserve_helper().ok_or(Status::OutOfMemory)?;
        self.epoch.protect_and_drain(&slot);
        let count = self.index.overflow_bucket_count();
        self.epoch.release(slot);
        Ok(count)
    }

    pub(crate) fn index_stats(&self) -> Result<IndexStats, Status> {
        let slot = self.epoch.reserve_helper().ok_or(Status::OutOfMemory)?;
        self.epoch.protect_and_drain(&slot);
        let stats = self.index.stats();
        self.epoch.release(slot);
        Ok(stats)
    }

    #[cfg(feature = "stats")]
    pub(crate) fn enable_stats_collection(&self) {
        self.stats.set_enabled(true);
        self.index.enable_stats_collection();
        if let Some(rc) = &self.read_cache {
            rc.enable_stats_collection();
        }
    }

    #[cfg(feature = "stats")]
    pub(crate) fn disable_stats_collection(&self) {
        self.stats.set_enabled(false);
        self.index.disable_stats_collection();
        if let Some(rc) = &self.read_cache {
            rc.disable_stats_collection();
        }
    }

    #[cfg(feature = "stats")]
    pub(crate) fn stats_collection_enabled(&self) -> bool {
        self.stats.enabled()
    }

    #[cfg(feature = "stats")]
    pub(crate) fn store_stats(&self) -> super::stats::StoreStats {
        self.stats.snapshot(
            self.index.op_stats(),
            self.read_cache.as_ref().map(|rc| rc.stats()),
            self.hlog.device_io_stats(),
        )
    }

    #[cfg(feature = "stats")]
    pub(crate) fn reset_stats(&self) {
        self.stats.reset();
        self.index.reset_op_stats();
        if let Some(rc) = &self.read_cache {
            rc.reset_stats();
        }
        self.hlog.reset_device_io_stats();
    }

    #[cfg(feature = "stats")]
    pub(crate) fn read_cache_stats(&self) -> Option<super::stats::ReadCacheStats> {
        self.read_cache.as_ref().map(|rc| rc.stats())
    }

    #[cfg(feature = "stats")]
    pub(crate) fn hash_index_op_stats(&self) -> super::stats::HashIndexOpStats {
        self.index.op_stats()
    }

    #[cfg(feature = "stats")]
    pub(crate) fn io_stats(&self) -> Option<super::stats::IoStats> {
        self.hlog.device_io_stats()
    }

    pub(crate) fn start_session(&self) -> Session<'_, K, V> {
        Session::new(self, super::guid::Guid::new(), 0)
    }

    pub(crate) fn start_session_with_guid(&self, guid: super::guid::Guid) -> Session<'_, K, V> {
        Session::new(self, guid, 0)
    }

    pub(crate) fn try_start_session(&self) -> Option<Session<'_, K, V>> {
        Session::try_new(self, super::guid::Guid::new(), 0)
    }

    pub(crate) fn try_start_session_with_guid(
        &self,
        guid: super::guid::Guid,
    ) -> Option<Session<'_, K, V>> {
        Session::try_new(self, guid, 0)
    }

    #[inline(always)]
    pub(crate) fn record(&self, address: Address) -> Record<K, V> {
        // SAFETY: callers only pass addresses in [head, tail) under epoch
        // protection; such addresses are aligned to `Layout::<K, V>::RECORD_ALIGN`.
        unsafe { Record::from_ptr(self.hlog.get(address)) }
    }

    /// True when `previous` is either `Address::INVALID` (end of chain) or a
    /// strictly older record-aligned address in the main hybrid log.
    #[inline(always)]
    pub(crate) fn valid_previous(&self, previous: Address, current: Address) -> bool {
        previous == Address::INVALID
            || (previous < current
                && previous >= Address::new(0, super::hlog::FIRST_VALID_OFFSET)
                && self.hlog.valid_record_boundary(previous))
    }

    /// Follows `previous` links from `address` while it is in memory.
    #[inline(always)]
    fn trace_back<C: KeyContext<K>>(
        &self,
        ctx: &C,
        mut address: Address,
        head: Address,
    ) -> Address {
        while address >= head {
            let record = self.record(address);
            // SAFETY: published records have initialized keys.
            if unsafe { ctx.key_equals_ptr(record.key_ptr()) } {
                break;
            }
            let prev = record.info().previous();
            if prev >= address {
                address = Address::INVALID;
                break;
            }
            address = prev;
        }
        address
    }

    #[cfg(test)]
    pub(crate) fn block_allocate(&self, slot: &SlotId, size: u64) -> Result<Address, Status> {
        self.block_allocate_tracked(slot, size)
            .map(|(addr, _)| addr)
    }

    /// Invokes any installed refresh callback outside internal store locks.
    #[cold]
    #[inline(never)]
    pub(crate) fn invoke_refresh_callback(&self) {
        let cb = {
            let guard = self
                .refresh_callback
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard.clone()
        };
        if let Some(cb) = cb {
            cb();
        }
    }

    /// Wakes any threads blocked in `try_start_session_timeout`.
    /// Acquires only the strict leaf `admission_wait` mutex.
    pub(crate) fn notify_admission_waiters(&self) {
        let mut seq = self
            .admission_wait
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        *seq = seq.wrapping_add(1);
        self.admission_wait.1.notify_all();
    }

    /// Allocates `size` bytes from the hybrid log, returning `Ok((address, refreshed))`
    /// where `refreshed` is true iff the session advanced its epoch while
    /// waiting for a log frame (in which case any previously located index
    /// `Slot` must not be dereferenced directly).
    ///
    /// Returns `Err(Status::IoError)` when an earlier log flush failed and no
    /// frame can be freed to open the next page, or `Err(Status::OutOfMemory)`
    /// when [`Address::MAX_PAGE`] has been exhausted.
    pub(crate) fn block_allocate_tracked(
        &self,
        slot: &SlotId,
        size: u64,
    ) -> Result<(Address, bool), Status> {
        let mut refreshed = false;
        loop {
            // SAFETY: the session retains its reserved epoch slot throughout
            // this synchronous call and cannot reserve concurrently with it.
            // Waiting for the closed page also avoids repeated rejected work.
            match unsafe {
                self.hlog
                    .reserve_for_session_aligned(size, Layout::<K, V>::RECORD_ALIGN as u64)
            } {
                Allocation::Ok(address) => return Ok((address, refreshed)),
                Allocation::PageFull(page) | Allocation::Retry(page) => loop {
                    match self.hlog.new_page(page) {
                        super::hlog::NewPageResult::Opened => break,
                        super::hlog::NewPageResult::Exhausted => return Err(Status::OutOfMemory),
                        super::hlog::NewPageResult::Wait => {
                            if self.hlog.flush_failed() {
                                return Err(Status::IoError);
                            }
                            refreshed = true;
                            self.hlog.try_complete_device();
                            self.epoch.protect_and_drain(slot);
                            std::thread::yield_now();
                        }
                    }
                },
            }
        }
    }

    /// Publishes `new_address` into `slot` when `block_allocate_tracked` did
    /// not advance the epoch; otherwise re-locates the entry by `hash()` to
    /// avoid touching an overflow bucket that may have been reclaimed during
    /// the epoch refresh.
    #[inline(always)]
    pub(crate) fn try_update_after_alloc(
        &self,
        slot: super::index::Slot<'_>,
        new_address: Address,
        refreshed: bool,
        hash: impl FnOnce() -> u64,
    ) -> bool {
        if !refreshed {
            slot.try_update(new_address)
        } else {
            self.try_update_after_refresh(hash(), slot.entry, new_address)
        }
    }

    #[cold]
    #[inline(never)]
    fn try_update_after_refresh(
        &self,
        hash: u64,
        expected: super::index::Entry,
        new_address: Address,
    ) -> bool {
        self.index
            .find(hash)
            .is_some_and(|fresh| fresh.entry == expected && fresh.try_update(new_address))
    }

    /// Version classification of the newest record at `entry` relative to the
    /// active CPR checkpoint's `cpr_start_tail`.
    #[inline(always)]
    pub(crate) fn latest_version(&self, entry: Address, head: Address) -> EntryVersion {
        if entry < self.cpr_start_tail.load() {
            EntryVersion::Prior
        } else if entry >= head {
            EntryVersion::Resident(self.record(entry).info().version())
        } else {
            EntryVersion::Evicted
        }
    }

    /// Re-reads the current index slot's version under a held checkpoint lock.
    #[inline(always)]
    pub(crate) fn locked_latest_version(&self, hash: u64) -> EntryVersion {
        self.index.find(hash).map_or(EntryVersion::Prior, |slot| {
            let entry = self.skip_read_cache(slot.entry.address());
            self.latest_version(entry, self.hlog.head.load())
        })
    }

    /// True if a `Phase::Prepare` session at version `v` observing `latest`
    /// must shift to `v + 1`.
    ///
    /// For `EntryVersion::Evicted`, checks the global state phase after the
    /// index `Acquire` load: if global state is still in `Phase::Prepare`, no
    /// `v + 1` writer exists yet so the evicted record cannot be `v + 1` (and
    /// shifting would deadlock on the `Prepare` barrier). If global state has
    /// already moved to `InProgress` or later, shifting advances immediately.
    #[inline(always)]
    pub(crate) fn entry_requires_shift(&self, latest: EntryVersion, session_version: u32) -> bool {
        match latest {
            EntryVersion::Prior => false,
            EntryVersion::Resident(record) => is_next_record_version(record, session_version),
            EntryVersion::Evicted => self.state.load().phase != Phase::Prepare,
        }
    }

    /// CPR rules for an update outside REST (FASTER InternalUpsert/Rmw/Delete).
    #[cold]
    pub(crate) fn cpr_gate(
        &self,
        mode: OpMode,
        hash: u64,
        latest: EntryVersion,
    ) -> (Gate, LockGuard<'_>) {
        // The table exists from checkpoint start until every session has left
        // PERSISTENCE_CALLBACK, the only phase that needs no locks.
        let locks = || {
            self.locks()
                .expect("checkpoint locks exist before WAIT_FLUSH")
        };
        match mode.phase {
            Phase::Prepare if mode.holds_old => (Gate::Normal, LockGuard::none()),
            Phase::Prepare => {
                if !locks().try_lock_old(hash) {
                    return (Gate::Shift, LockGuard::none());
                }
                let guard = LockGuard::old(locks(), hash);
                // A new-version writer can publish and release its lock after
                // our index snapshot but before we acquire the old side.
                // Recheck while holding the lock before admitting a v request.
                let locked_latest = self.locked_latest_version(hash);
                if self.entry_requires_shift(latest, mode.version)
                    || self.entry_requires_shift(locked_latest, mode.version)
                {
                    (Gate::Shift, guard)
                } else {
                    (Gate::Normal, guard)
                }
            }
            Phase::InProgress if latest.is_older_than(mode.version) => {
                if locks().try_lock_new(hash) {
                    (Gate::ForceRcu, LockGuard::new(locks(), hash))
                } else {
                    (Gate::RetryLater, LockGuard::none())
                }
            }
            Phase::WaitPending if latest.is_older_than(mode.version) => {
                if locks().old_locked(hash) {
                    (Gate::RetryLater, LockGuard::none())
                } else {
                    (Gate::ForceRcu, LockGuard::none())
                }
            }
            Phase::WaitFlush | Phase::PersistenceCallback if latest.is_older_than(mode.version) => {
                (Gate::ForceRcu, LockGuard::none())
            }
            _ => (Gate::Normal, LockGuard::none()),
        }
    }

    /// Takes the old-side lock for a request about to go pending in PREPARE.
    /// Returns `Some(marked)`, or `None` if the session must shift to v+1.
    #[inline]
    pub(crate) fn mark_pending(
        &self,
        mode: OpMode,
        hash: u64,
        guard: LockGuard<'_>,
    ) -> Option<bool> {
        if mode.phase != Phase::Prepare {
            return Some(mode.holds_old);
        }
        if mode.holds_old || guard.keep_old() {
            return Some(true);
        }
        let locks = self.locks().expect("checkpoint locks exist outside REST");
        locks.try_lock_old(hash).then_some(true)
    }

    #[inline(always)]
    pub(crate) fn internal_read<const ABORT: bool, C: ReadContext<K, V>>(
        &self,
        ctx: &mut C,
        mode: OpMode,
    ) -> Outcome {
        if mode.plain {
            self.read_attempt::<false, ABORT, C>(ctx, mode)
        } else {
            self.read_general::<ABORT, C>(ctx, mode)
        }
    }

    /// Reads outside the plain fast path, kept out of line so the fast path
    /// stays small enough to inline fully.
    #[inline(never)]
    fn read_general<const ABORT: bool, C: ReadContext<K, V>>(
        &self,
        ctx: &mut C,
        mode: OpMode,
    ) -> Outcome {
        self.read_attempt::<true, ABORT, C>(ctx, mode)
    }

    /// Returns whether an in-place mutation (`put_atomic_ptr`, `rmw_atomic_ptr`,
    /// or `set_tombstone`) on `address` is safe with respect to CPR checkpoint
    /// snapshot atomicity.
    ///
    /// Even when a hash-tag collision chain's head is already at `v + 1` (causing
    /// `cpr_gate` to return `Gate::Normal`), a matched record deeper in the chain
    /// may still belong to version `v` (or precede `cpr_start_tail`) and must not
    /// be mutated in place during `v + 1`.
    #[inline(always)]
    fn cpr_allows_in_place(&self, mode: OpMode, address: Address, info: RecordInfo) -> bool {
        !matches!(
            mode.phase,
            Phase::InProgress | Phase::WaitPending | Phase::WaitFlush | Phase::PersistenceCallback
        ) || (address >= self.cpr_start_tail.load()
            && record_matches_version(info.version(), mode.version))
    }

    /// `RC`: index entries may point into the read cache.
    #[inline(always)]
    fn read_attempt<const RC: bool, const ABORT: bool, C: ReadContext<K, V>>(
        &self,
        ctx: &mut C,
        mode: OpMode,
    ) -> Outcome {
        let hash = ctx.key_hash();
        let Some(slot) = self.index.find(hash) else {
            return Outcome::Done(Status::NotFound);
        };
        let mut entry = slot.entry.address();
        if RC && entry.in_read_cache() {
            if mode.phase == Phase::Prepare {
                // During PREPARE, read-cache records do not carry a CPR version;
                // bypass the cache so `read_from_entry` evaluates the underlying
                // log entry's version and shifts to `v + 1` if needed.
                entry = self.skip_read_cache(entry);
            } else {
                match self.read_cached(ctx, slot, entry) {
                    Ok(status) => return Outcome::Done(status),
                    Err(address) => entry = address,
                }
            }
        }
        self.read_from_entry::<RC, ABORT, C>(ctx, mode, hash, entry, slot.entry.address(), None)
    }

    #[inline(always)]
    pub(crate) fn read_from_entry<
        const CHECKPOINT: bool,
        const ABORT: bool,
        C: ReadContext<K, V>,
    >(
        &self,
        ctx: &mut C,
        mode: OpMode,
        hash: u64,
        entry: Address,
        observed: Address,
        cold_begin: Option<Address>,
    ) -> Outcome {
        let head = self.hlog.head.load();
        if CHECKPOINT
            && mode.phase == Phase::Prepare
            && !mode.holds_old
            && self.entry_requires_shift(self.latest_version(entry, head), mode.version)
        {
            return Outcome::Shift;
        }
        let address = self.trace_back(ctx, entry, head);
        if address >= head {
            let record = self.record(address);
            if record.info().tombstone() {
                return Outcome::Done(if ABORT {
                    Status::Aborted
                } else {
                    Status::NotFound
                });
            }
            // safe_read_only never exceeds read_only. Mutable-tail reads can
            // use the inline boundary without following shared flush state;
            // the fuzzy region still needs the epoch-safe boundary.
            let atomic =
                address >= self.hlog.read_only.load() || address >= self.hlog.safe_read_only();
            // SAFETY: The complete published value stays live under the epoch.
            unsafe { ctx.get_from_log(record.value_ptr(), atomic) };
            Outcome::Done(Status::Ok)
        } else if address < cold_begin.unwrap_or_else(|| self.hlog.begin.load()) {
            Outcome::Done(Status::NotFound)
        } else if !CHECKPOINT {
            Outcome::Disk {
                address,
                observed,
                marked: mode.holds_old,
            }
        } else {
            match self.mark_pending(mode, hash, LockGuard::none()) {
                Some(marked) => Outcome::Disk {
                    address,
                    observed,
                    marked,
                },
                None => Outcome::Shift,
            }
        }
    }

    #[inline(always)]
    pub(crate) fn internal_upsert<C: UpsertContext<K, V>>(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        mode: OpMode,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Outcome {
        if mode.plain {
            self.upsert_loop::<true, false, C>(
                slot_id,
                ctx,
                mode,
                #[cfg(feature = "stats")]
                invalidations,
            )
        } else {
            self.upsert_general(
                slot_id,
                ctx,
                mode,
                #[cfg(feature = "stats")]
                invalidations,
            )
        }
    }

    /// Upserts outside the plain fast path, kept out of line.
    #[inline(never)]
    fn upsert_general<C: UpsertContext<K, V>>(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        mode: OpMode,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Outcome {
        if mode.phase == Phase::Rest {
            self.upsert_loop::<true, true, C>(
                slot_id,
                ctx,
                mode,
                #[cfg(feature = "stats")]
                invalidations,
            )
        } else {
            self.upsert_loop::<false, true, C>(
                slot_id,
                ctx,
                mode,
                #[cfg(feature = "stats")]
                invalidations,
            )
        }
    }

    #[inline(always)]
    fn upsert_loop<const REST: bool, const RC: bool, C: UpsertContext<K, V>>(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        mode: OpMode,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Outcome {
        let hash = ctx.key_hash();
        loop {
            match self.upsert_attempt::<REST, RC, C>(
                slot_id,
                ctx,
                mode,
                hash,
                #[cfg(feature = "stats")]
                invalidations,
            ) {
                Attempt::Done(status) => return Outcome::Done(status),
                Attempt::Retry => {}
                Attempt::Shift => return Outcome::Shift,
                Attempt::RetryLater(marked) => return Outcome::RetryLater { marked },
                Attempt::Disk(..) => unreachable!("blind upserts never read the device"),
            }
        }
    }

    #[inline(always)]
    fn upsert_attempt<const REST: bool, const RC: bool, C: UpsertContext<K, V>>(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        mode: OpMode,
        hash: u64,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Attempt {
        let slot = self.index.find_or_create(hash);
        self.hlog.prefetch_for_write(slot.entry.address());
        // Load both boundaries before touching the record, as FASTER does.
        let head = self.hlog.head.load();
        let read_only = self.hlog.read_only.load();
        let entry = if RC {
            self.skip_and_invalidate(slot.entry.address(), ctx)
        } else {
            slot.entry.address()
        };
        let (gate, _guard) = if REST {
            (Gate::Normal, LockGuard::none())
        } else {
            self.cpr_gate(mode, hash, self.latest_version(entry, head))
        };
        match gate {
            Gate::Normal => {}
            Gate::ForceRcu => {}
            Gate::Shift => return Attempt::Shift,
            Gate::RetryLater => return Attempt::RetryLater(mode.holds_old),
        }
        let address = self.trace_back(ctx, entry, head);
        if gate == Gate::Normal && address >= read_only {
            let record = self.record(address);
            let info = record.info();
            if !info.tombstone()
                && (REST || self.cpr_allows_in_place(mode, address, info))
                // SAFETY: published record in the mutable region.
                && unsafe { ctx.put_atomic_ptr(record.value_ptr()) }
            {
                return Attempt::Done(Status::Ok);
            }
        }
        self.upsert_append(
            slot_id,
            ctx,
            slot,
            entry,
            mode.version,
            #[cfg(feature = "stats")]
            invalidations,
        )
    }

    /// Appends a new record for an upsert. Kept out of line so the in-place
    /// update stays on the straight-line hot path.
    #[cold]
    #[inline(never)]
    fn upsert_append<C: UpsertContext<K, V>>(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        slot: super::index::Slot<'_>,
        previous: Address,
        version: u32,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Attempt {
        let (new_address, refreshed) =
            match self.append_upsert_record_tracked(slot_id, ctx, previous, version, false) {
                Ok(alloc) => alloc,
                Err(status) => return Attempt::Done(status),
            };
        if self.try_update_after_alloc(slot, new_address, refreshed, || ctx.key_hash()) {
            Attempt::Done(Status::Ok)
        } else {
            self.record(new_address).set_invalid();
            #[cfg(feature = "stats")]
            {
                *invalidations = invalidations.saturating_add(1);
            }
            Attempt::Retry
        }
    }

    #[inline(always)]
    pub(crate) fn append_upsert_record<C: UpsertContext<K, V>>(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        previous: Address,
        version: u32,
        tombstone: bool,
    ) -> Result<Address, Status> {
        self.append_upsert_record_tracked(slot_id, ctx, previous, version, tombstone)
            .map(|(addr, _)| addr)
    }

    #[inline(always)]
    fn append_upsert_record_tracked<C: UpsertContext<K, V>>(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        previous: Address,
        version: u32,
        tombstone: bool,
    ) -> Result<(Address, bool), Status> {
        let value_size = ctx.value_size();
        let size = Layout::<K, V>::size(ctx.key_size(), value_size);
        let (new_address, refreshed) = self.block_allocate_tracked(slot_id, size as u64)?;
        let record = self.record(new_address);
        let info = RecordInfo::new(previous, version, tombstone);
        // SAFETY: freshly allocated and not yet published.
        let guard = unsafe { ReservationGuard::new(record, size) };
        // SAFETY: freshly allocated and not yet published.
        unsafe {
            let value = record.initialize_key(ctx, value_size);
            ctx.put(value);
            record.publish(info);
        };
        guard.disarm();
        Ok((new_address, refreshed))
    }

    #[inline(always)]
    pub(crate) fn internal_rmw<const CREATE: bool, const ABORT: bool, C: RmwContext<K, V>>(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        mode: OpMode,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Outcome {
        if mode.plain {
            self.rmw_loop::<true, false, CREATE, ABORT, C>(
                slot_id,
                ctx,
                mode,
                #[cfg(feature = "stats")]
                invalidations,
            )
        } else {
            self.rmw_general::<CREATE, ABORT, C>(
                slot_id,
                ctx,
                mode,
                #[cfg(feature = "stats")]
                invalidations,
            )
        }
    }

    /// RMWs outside the plain fast path, kept out of line.
    #[inline(never)]
    fn rmw_general<const CREATE: bool, const ABORT: bool, C: RmwContext<K, V>>(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        mode: OpMode,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Outcome {
        if mode.phase == Phase::Rest {
            self.rmw_loop::<true, true, CREATE, ABORT, C>(
                slot_id,
                ctx,
                mode,
                #[cfg(feature = "stats")]
                invalidations,
            )
        } else {
            self.rmw_loop::<false, true, CREATE, ABORT, C>(
                slot_id,
                ctx,
                mode,
                #[cfg(feature = "stats")]
                invalidations,
            )
        }
    }

    #[inline(always)]
    fn rmw_loop<
        const REST: bool,
        const RC: bool,
        const CREATE: bool,
        const ABORT: bool,
        C: RmwContext<K, V>,
    >(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        mode: OpMode,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Outcome {
        let hash = ctx.key_hash();
        loop {
            match self.rmw_attempt::<REST, RC, CREATE, ABORT, C>(
                slot_id,
                ctx,
                mode,
                hash,
                #[cfg(feature = "stats")]
                invalidations,
            ) {
                Attempt::Done(status) => return Outcome::Done(status),
                Attempt::Disk(address, observed, marked) => {
                    return Outcome::Disk {
                        address,
                        observed,
                        marked,
                    };
                }
                Attempt::RetryLater(marked) => return Outcome::RetryLater { marked },
                Attempt::Shift => return Outcome::Shift,
                Attempt::Retry => {}
            }
        }
    }

    /// Continues an RMW whose source came from the device (`None` if the key
    /// was not found there). Restarts if a newer record was published meanwhile.
    ///
    /// # Safety
    /// Any supplied `*const V` must be properly aligned and point to a complete,
    /// initialized `V` that stays live for the duration of this call.
    pub(crate) unsafe fn rmw_from_disk<
        const CREATE: bool,
        const ABORT: bool,
        C: RmwContext<K, V>,
    >(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        mode: OpMode,
        observed: Address,
        source: Option<(*const V, bool)>,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Outcome {
        let hash = ctx.key_hash();
        let slot = self.index.find_or_create(hash);
        if self.skip_and_invalidate(slot.entry.address(), ctx) != observed {
            return self.internal_rmw::<CREATE, ABORT, C>(
                slot_id,
                ctx,
                mode,
                #[cfg(feature = "stats")]
                invalidations,
            );
        }
        // The request released any checkpoint lock when it went pending, so
        // apply the CPR rules again before appending: a v+1 copy must not
        // overtake a still-pending v request on the same key.
        let (gate, _guard) = if mode.phase == Phase::Rest {
            (Gate::Normal, LockGuard::none())
        } else {
            let head = self.hlog.head.load();
            self.cpr_gate(mode, hash, self.latest_version(observed, head))
        };
        match gate {
            Gate::Normal | Gate::ForceRcu => {}
            Gate::Shift => return Outcome::Shift,
            Gate::RetryLater => {
                return Outcome::RetryLater {
                    marked: mode.holds_old,
                };
            }
        }
        let value = source
            .filter(|(_, tombstone)| !tombstone)
            .map(|(value, _)| value);
        if !CREATE && value.is_none() {
            return Outcome::Done(if ABORT && source.is_some() {
                Status::Aborted
            } else {
                Status::NotFound
            });
        }
        // SAFETY: caller guarantees `value` stays live and valid during this call.
        match unsafe {
            self.publish_rmw(
                slot_id,
                ctx,
                slot,
                observed,
                mode.version,
                value,
                #[cfg(feature = "stats")]
                invalidations,
            )
        } {
            Ok(true) => Outcome::Done(Status::Ok),
            Ok(false) => self.internal_rmw::<CREATE, ABORT, C>(
                slot_id,
                ctx,
                mode,
                #[cfg(feature = "stats")]
                invalidations,
            ),
            Err(status) => Outcome::Done(status),
        }
    }

    /// Publishes a routed RMW only against the hot chain it checked before
    /// falling back. Read-cache insertion and eviction preserve that chain.
    ///
    /// # Safety
    /// Any supplied `*const V` must be properly aligned and point to a complete,
    /// initialized `V` that stays live for the duration of this call.
    pub(crate) unsafe fn insert_rmw_if_head<C: RmwContext<K, V>>(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        mode: OpMode,
        expected: Address,
        source: Option<*const V>,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Outcome {
        let hash = ctx.key_hash();
        let slot = self.index.find_or_create(hash);
        if self.skip_read_cache(slot.entry.address()) != expected {
            return Outcome::Done(Status::Aborted);
        }
        let (gate, _guard) = if mode.phase == Phase::Rest {
            (Gate::Normal, LockGuard::none())
        } else {
            let head = self.hlog.head.load();
            self.cpr_gate(mode, hash, self.latest_version(expected, head))
        };
        match gate {
            Gate::Normal | Gate::ForceRcu => {}
            Gate::Shift => return Outcome::Shift,
            Gate::RetryLater => {
                return Outcome::RetryLater {
                    marked: mode.holds_old,
                };
            }
        }
        self.skip_and_invalidate(slot.entry.address(), ctx);
        // SAFETY: caller guarantees `source` stays live and valid during this call.
        match unsafe {
            self.publish_rmw(
                slot_id,
                ctx,
                slot,
                expected,
                mode.version,
                source,
                #[cfg(feature = "stats")]
                invalidations,
            )
        } {
            Ok(true) => Outcome::Done(Status::Ok),
            Ok(false) => Outcome::Done(Status::Aborted),
            Err(status) => Outcome::Done(status),
        }
    }

    /// Appends an RMW record directly to the log without touching the in-memory
    /// hash index; used by `ColdStore` where `ColdIndex` owns chain heads.
    ///
    /// # Safety
    /// Any supplied `*const V` must be properly aligned and point to a complete,
    /// initialized `V` that stays live for the duration of this call.
    pub(crate) unsafe fn append_rmw_record<C: RmwContext<K, V>>(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        previous: Address,
        version: u32,
        source: Option<*const V>,
    ) -> Result<Address, Status> {
        let value_size = source.map_or_else(
            || ctx.initial_value_size(),
            // SAFETY: caller guarantees `old` points to a complete, live `V`.
            |old| unsafe { ctx.copy_value_size_ptr(old) },
        );
        let size = Layout::<K, V>::size(ctx.key_size(), value_size);
        let (new_address, _) = self.block_allocate_tracked(slot_id, size as u64)?;
        let record = self.record(new_address);
        let info = RecordInfo::new(previous, version, false);
        // SAFETY: freshly allocated and not yet published.
        let guard = unsafe { ReservationGuard::new(record, size) };
        // SAFETY: freshly allocated and not yet published; `source` stays owned
        // by the caller for the duration of this call.
        unsafe {
            let value = record.initialize_key(ctx, value_size);
            match source {
                Some(old) => ctx.rmw_copy_ptr(old, value),
                None => ctx.rmw_initial(value),
            }
            record.publish(info);
        }
        guard.disarm();
        Ok(new_address)
    }

    /// Appends from an owned source that cannot be evicted by allocation.
    #[allow(clippy::too_many_arguments)]
    unsafe fn publish_rmw<C: RmwContext<K, V>>(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        slot: super::index::Slot<'_>,
        previous: Address,
        version: u32,
        source: Option<*const V>,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Result<bool, Status> {
        let value_size = source.map_or_else(
            || ctx.initial_value_size(),
            // SAFETY: caller guarantees `old` points to a complete, live `V`.
            |old| unsafe { ctx.copy_value_size_ptr(old) },
        );
        let size = Layout::<K, V>::size(ctx.key_size(), value_size);
        let (new_address, refreshed) = self.block_allocate_tracked(slot_id, size as u64)?;
        let record = self.record(new_address);
        let info = RecordInfo::new(previous, version, false);
        // SAFETY: freshly allocated and not yet published.
        let guard = unsafe { ReservationGuard::new(record, size) };
        // SAFETY: freshly allocated; the source remains owned by the caller.
        unsafe {
            let value = record.initialize_key(ctx, value_size);
            match source {
                Some(old) => ctx.rmw_copy_ptr(old, value),
                None => ctx.rmw_initial(value),
            }
            record.publish(info);
        };
        guard.disarm();
        if self.try_update_after_alloc(slot, new_address, refreshed, || ctx.key_hash()) {
            Ok(true)
        } else {
            record.set_invalid();
            #[cfg(feature = "stats")]
            {
                *invalidations = invalidations.saturating_add(1);
            }
            Ok(false)
        }
    }

    #[inline(always)]
    fn rmw_attempt<
        const REST: bool,
        const RC: bool,
        const CREATE: bool,
        const ABORT: bool,
        C: RmwContext<K, V>,
    >(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        mode: OpMode,
        hash: u64,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Attempt {
        let slot = self.index.find_or_create(hash);
        self.hlog.prefetch_for_write(slot.entry.address());
        let head = self.hlog.head.load();
        let read_only = self.hlog.read_only.load();
        let entry = if RC {
            self.skip_and_invalidate(slot.entry.address(), ctx)
        } else {
            slot.entry.address()
        };
        let (gate, guard) = if REST {
            (Gate::Normal, LockGuard::none())
        } else {
            self.cpr_gate(mode, hash, self.latest_version(entry, head))
        };
        match gate {
            Gate::Normal | Gate::ForceRcu => {}
            Gate::Shift => return Attempt::Shift,
            Gate::RetryLater => return Attempt::RetryLater(mode.holds_old),
        }
        let mut address = entry;
        while address >= head {
            let record = self.record(address);
            // SAFETY: published record protected by the session's epoch.
            if unsafe { ctx.key_equals_ptr(record.key_ptr()) } {
                // Reuse the matching record instead of resolving its frame again.
                let info = record.info();
                if address >= read_only
                    && gate == Gate::Normal
                    && !info.tombstone()
                    && (REST || self.cpr_allows_in_place(mode, address, info))
                    // SAFETY: published record in the mutable region.
                    && unsafe { ctx.rmw_atomic_ptr(record.value_ptr()) }
                {
                    return Attempt::Done(Status::Ok);
                }
                break;
            }
            let prev = record.info().previous();
            if prev >= address {
                address = Address::INVALID;
                break;
            }
            address = prev;
        }
        if address < read_only {
            if address >= self.hlog.safe_read_only() {
                // Fuzzy region: another session may still update in place, so a
                // copy could lose its update. Retry once safe_read_only advances.
                return match self.mark_pending(mode, hash, guard) {
                    Some(marked) => Attempt::RetryLater(marked),
                    None => Attempt::Shift,
                };
            } else if address >= self.hlog.begin.load() && address < head {
                return match self.mark_pending(mode, hash, guard) {
                    Some(marked) => Attempt::Disk(address, entry, marked),
                    None => Attempt::Shift,
                };
            }
        }
        self.rmw_append::<CREATE, ABORT, C>(
            slot_id,
            ctx,
            slot,
            RecordInfo::new(entry, mode.version, false),
            address,
            head,
            #[cfg(feature = "stats")]
            invalidations,
        )
    }

    /// Keeps allocation and copying out of the in-place update's hot path.
    /// The caller retains its CPR guard until this attempt returns.
    #[cold]
    #[inline(never)]
    #[allow(clippy::too_many_arguments)]
    fn rmw_append<const CREATE: bool, const ABORT: bool, C: RmwContext<K, V>>(
        &self,
        slot_id: &SlotId,
        ctx: &mut C,
        slot: super::index::Slot<'_>,
        info: RecordInfo,
        address: Address,
        head: Address,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Attempt {
        let record = (address >= head).then(|| self.record(address));
        let source = record.as_ref().filter(|record| !record.info().tombstone());
        if !CREATE && source.is_none() {
            return Attempt::Done(if ABORT && record.is_some() {
                Status::Aborted
            } else {
                Status::NotFound
            });
        }
        let value_size = source.map_or_else(
            || ctx.initial_value_size(),
            |old| {
                // SAFETY: published source still protected before allocation.
                unsafe { ctx.copy_value_size_ptr(old.value_ptr()) }
            },
        );
        let size = Layout::<K, V>::size(ctx.key_size(), value_size);
        let (new_address, refreshed) = match self.block_allocate_tracked(slot_id, size as u64) {
            Ok(alloc) => alloc,
            Err(status) => return Attempt::Done(status),
        };
        let record = self.record(new_address);
        // SAFETY: freshly allocated and not yet published.
        let guard = unsafe { ReservationGuard::new(record, size) };
        if source.is_some() && address < self.hlog.head.load() {
            // Allocation refreshed the epoch and evicted the source. Dropping
            // `guard` writes an atomic skip header without ever publishing an
            // uninitialized or transient non-tombstone record.
            drop(guard);
            #[cfg(feature = "stats")]
            {
                *invalidations = invalidations.saturating_add(1);
            }
            return Attempt::Retry;
        }
        // SAFETY: fresh destination; any source is still resident and protected.
        unsafe {
            let value = record.initialize_key(ctx, value_size);
            match source {
                Some(old) => ctx.rmw_copy_ptr(old.value_ptr(), value),
                None => ctx.rmw_initial(value),
            }
            record.publish(info);
        };
        guard.disarm();
        if self.try_update_after_alloc(slot, new_address, refreshed, || ctx.key_hash()) {
            Attempt::Done(Status::Ok)
        } else {
            record.set_invalid();
            #[cfg(feature = "stats")]
            {
                *invalidations = invalidations.saturating_add(1);
            }
            Attempt::Retry
        }
    }

    #[inline]
    pub(crate) fn internal_delete<const FORCE: bool, C: DeleteContext<K>>(
        &self,
        slot_id: &SlotId,
        ctx: &C,
        mode: OpMode,
        #[cfg(feature = "stats")] invalidations: &mut u32,
    ) -> Outcome {
        let hash = ctx.key_hash();
        loop {
            let Some(slot) = (if FORCE {
                Some(self.index.find_or_create(hash))
            } else {
                self.index.find(hash)
            }) else {
                return Outcome::Done(Status::NotFound);
            };
            let head = self.hlog.head.load();
            let read_only = self.hlog.read_only.load();
            let entry = self.skip_and_invalidate(slot.entry.address(), ctx);
            let (gate, _guard) = if mode.phase == Phase::Rest {
                (Gate::Normal, LockGuard::none())
            } else {
                self.cpr_gate(mode, hash, self.latest_version(entry, head))
            };
            match gate {
                Gate::Normal | Gate::ForceRcu => {}
                Gate::Shift => return Outcome::Shift,
                Gate::RetryLater => {
                    return Outcome::RetryLater {
                        marked: mode.holds_old,
                    };
                }
            }
            let address = self.trace_back(ctx, entry, head);
            if gate == Gate::Normal && address >= read_only {
                let record = self.record(address);
                let info = record.info();
                if mode.phase == Phase::Rest || self.cpr_allows_in_place(mode, address, info) {
                    let previous = info.previous();
                    record.set_tombstone();
                    if !FORCE
                        && slot.entry.address() == address
                        && previous < self.hlog.begin.load()
                    {
                        let _ = slot.try_clear();
                    }
                    return Outcome::Done(Status::Ok);
                }
            }
            if !FORCE && address < self.hlog.begin.load() {
                return Outcome::Done(Status::NotFound);
            }
            let value_size = ctx.value_size().unwrap_or(size_of::<V>() as u32);
            let size = Layout::<K, V>::size(ctx.key_size(), value_size);
            let (new_address, refreshed) = match self.block_allocate_tracked(slot_id, size as u64) {
                Ok(alloc) => alloc,
                Err(status) => return Outcome::Done(status),
            };
            let record = self.record(new_address);
            let info = RecordInfo::new(entry, mode.version, true);
            // SAFETY: freshly allocated and not yet published.
            let guard = unsafe { ReservationGuard::new(record, size) };
            // SAFETY: freshly allocated and not yet published.
            unsafe { record.initialize_tombstone(info, ctx, value_size) };
            guard.disarm();
            if self.try_update_after_alloc(slot, new_address, refreshed, || hash) {
                return Outcome::Done(Status::Ok);
            }
            record.set_invalid();
            #[cfg(feature = "stats")]
            {
                *invalidations = invalidations.saturating_add(1);
            }
        }
    }
}

/// Version status of an index entry relative to the active CPR checkpoint.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum EntryVersion {
    /// Absent (`Address::INVALID`) or allocated before `cpr_start_tail` (`<= v`).
    Prior,
    /// Allocated at/after `cpr_start_tail` and resident in memory (`v` or `v + 1`).
    Resident(u32),
    /// Allocated at/after `cpr_start_tail` and already evicted below `head`.
    Evicted,
}

impl EntryVersion {
    /// True if a `v + 1` session (`InProgress`..=`PersistenceCallback`) must
    /// treat the entry as belonging to `<= v` (forcing RCU and lock checks).
    #[inline(always)]
    pub(crate) fn is_older_than(self, session_version: u32) -> bool {
        match self {
            Self::Prior | Self::Evicted => true,
            Self::Resident(record) => !record_matches_version(record, session_version),
        }
    }
}

/// How an operation runs relative to the checkpoint state machine.
#[derive(Clone, Copy, Debug)]
pub(crate) struct OpMode {
    pub phase: Phase,
    /// REST without a read cache: no CPR rules and no cached entries.
    pub plain: bool,
    /// Version stamped on new records and compared with existing ones.
    pub version: u32,
    /// The request already holds the old-side lock for its key: it was
    /// marked in PREPARE and must still complete as a version-v operation.
    pub holds_old: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Gate {
    Normal,
    ForceRcu,
    Shift,
    RetryLater,
}

/// Releases a checkpoint lock side at the end of an attempt.
pub(crate) struct LockGuard<'a> {
    locks: Option<&'a CheckpointLocks>,
    hash: u64,
    new_side: bool,
}

impl<'a> LockGuard<'a> {
    pub(crate) fn none() -> Self {
        Self {
            locks: None,
            hash: 0,
            new_side: false,
        }
    }
    fn old(locks: &'a CheckpointLocks, hash: u64) -> Self {
        Self {
            locks: Some(locks),
            hash,
            new_side: false,
        }
    }
    fn new(locks: &'a CheckpointLocks, hash: u64) -> Self {
        Self {
            locks: Some(locks),
            hash,
            new_side: true,
        }
    }
    /// Hands a held old-side lock over to a pending request.
    fn keep_old(mut self) -> bool {
        let kept = self.locks.is_some() && !self.new_side;
        if kept {
            self.locks = None;
        }
        kept
    }
}

impl Drop for LockGuard<'_> {
    fn drop(&mut self) {
        if let Some(locks) = self.locks {
            if self.new_side {
                locks.unlock_new(self.hash);
            } else {
                locks.unlock_old(self.hash);
            }
        }
    }
}

#[cfg(all(test, not(feature = "stats")))]
const _: () = {
    assert!(std::mem::size_of::<OpMode>() == 8);
    assert!(std::mem::size_of::<RecordInfo>() == 8);
    assert!(std::mem::size_of::<Address>() == 8);
};

#[cfg(test)]
mod tests {
    use super::super::kv::ValueSlot;
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    #[derive(Clone)]
    struct Increment(u64);
    // SAFETY: The complete fixed-size key is owned and stable.
    unsafe impl KeyContext<u64> for Increment {
        fn key(&self) -> &u64 {
            &self.0
        }
    }
    // SAFETY: Every destination is fully initialized and shared updates are atomic.
    // Copying an immutable source follows the engine's CPR old/new-side exclusion.
    unsafe impl RmwContext<u64, AtomicU64> for Increment {
        fn rmw_initial(&mut self, slot: ValueSlot<'_, AtomicU64>) {
            slot.write(AtomicU64::new(1));
        }
        fn rmw_copy(&mut self, old: &AtomicU64, slot: ValueSlot<'_, AtomicU64>) {
            slot.write(AtomicU64::new(old.load(Ordering::Relaxed) + 1));
        }
        fn rmw_atomic(&mut self, value: &AtomicU64) -> bool {
            value.fetch_add(1, Ordering::Relaxed);
            true
        }
    }

    #[test]
    fn prepare_rejects_new_version_published_after_index_snapshot() {
        let store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
            index_buckets: 64,
            log: LogConfig {
                page_bits: 16,
                memory_pages: 16,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        });
        let slot = store.inner.epoch.reserve_helper().unwrap();
        store.inner.epoch.protect_and_drain(&slot);
        let mut op = Increment(0);
        let hash = op.key_hash();
        let rest = OpMode {
            phase: Phase::Rest,
            plain: true,
            version: 1,
            holds_old: false,
        };
        assert!(matches!(
            store.inner.internal_rmw::<true, false, _>(
                &slot,
                &mut op,
                rest,
                #[cfg(feature = "stats")]
                &mut 0
            ),
            Outcome::Done(Status::Ok)
        ));
        let locks = Box::into_raw(Box::new(CheckpointLocks::new(64)));
        store.inner.checkpoint_locks.store(locks, Ordering::Release);

        // Pause the old request after its index/version snapshot. The new
        // request then publishes under the new-side lock and releases it.
        let observed = store.inner.index.find(hash).unwrap().entry.address();
        let snapshot_version = store
            .inner
            .latest_version(observed, store.inner.hlog.head.load());
        assert_eq!(snapshot_version, EntryVersion::Resident(1));
        let new = OpMode {
            phase: Phase::InProgress,
            plain: false,
            version: 2,
            holds_old: false,
        };
        assert!(matches!(
            store.inner.internal_rmw::<true, false, _>(
                &slot,
                &mut op,
                new,
                #[cfg(feature = "stats")]
                &mut 0
            ),
            Outcome::Done(Status::Ok)
        ));
        let newest = store.inner.index.find(hash).unwrap().entry.address();
        assert_eq!(
            store
                .inner
                .latest_version(newest, store.inner.hlog.head.load()),
            EntryVersion::Resident(2)
        );
        let prepare = OpMode {
            phase: Phase::Prepare,
            plain: false,
            version: 1,
            holds_old: false,
        };
        let (gate, guard) = store.inner.cpr_gate(prepare, hash, snapshot_version);
        if gate == Gate::Normal {
            // This is the real disk-completion path after the stale request
            // retains an old-side lock. A changed index restarts the RMW.
            assert_eq!(store.inner.mark_pending(prepare, hash, guard), Some(true));
            let disk_value = AtomicU64::new(1);
            let pending = OpMode {
                holds_old: true,
                ..prepare
            };
            let outcome = {
                // SAFETY: `disk_value` stays live for the duration of `rmw_from_disk`.
                unsafe {
                    store.inner.rmw_from_disk::<true, false, _>(
                        &slot,
                        &mut op,
                        pending,
                        observed,
                        Some((&disk_value as *const AtomicU64, false)),
                        #[cfg(feature = "stats")]
                        &mut 0,
                    )
                }
            };
            assert!(matches!(outcome, Outcome::Done(Status::Ok)));
            store.inner.locks().unwrap().unlock_old(hash);
        } else {
            drop(guard);
        }
        // SAFETY: Both initialized records remain protected by the helper slot.
        let old_value = unsafe { store.inner.record(observed).value().load(Ordering::Relaxed) };
        // SAFETY: The new initialized record has the same epoch protection.
        let new_value = unsafe { store.inner.record(newest).value().load(Ordering::Relaxed) };
        store
            .inner
            .checkpoint_locks
            .store(std::ptr::null_mut(), Ordering::Release);
        // SAFETY: No operation retains a lock and this test owns the allocation.
        unsafe { drop(Box::from_raw(locks)) };
        store.inner.epoch.release(slot);
        assert_eq!(
            gate,
            Gate::Shift,
            "stale PREPARE must shift; old value={old_value}, new value={new_value}"
        );
        assert_eq!(old_value, 1);
        assert_eq!(new_value, 2);
    }

    #[test]
    fn try_update_after_refresh_handles_reclaimed_overflow_bucket() {
        let store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
            index_buckets: 1,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        });
        let slot_id = store.inner.epoch.reserve_helper().unwrap();
        store.inner.epoch.protect_and_drain(&slot_id);

        // 14 distinct tags in 1 primary bucket => primary (tags 0..7) + 1 overflow bucket (tags 7..14).
        // Tags 0..7 live at page 5; tags 7..14 expire below page 3.
        for tag in 0..14u64 {
            let hash = tag << 48;
            let addr = if tag < 7 {
                Address::new(5, 64 + tag * 8)
            } else {
                Address::new(1, 64 + tag * 8)
            };
            assert!(store.inner.index.find_or_create(hash).try_update(addr));
        }
        assert_eq!(store.inner.index.overflow_bucket_count(), 1);

        let hash_live = 0u64 << 48;
        let hash_expired = 10u64 << 48;
        let slot_live = store.inner.index.find(hash_live).unwrap();
        let slot_expired = store.inner.index.find(hash_expired).unwrap();

        // Reclaim the overflow bucket containing `slot_expired` and drain the epoch
        // so the underlying `Bucket` allocation is physically freed.
        let mut retired = super::super::index::RetiredBuckets::default();
        store
            .inner
            .index
            .garbage_collect_chunk(0, Address::new(3, 0), &|a| a, &mut retired);
        assert_eq!(retired.len(), 1);
        store
            .inner
            .index
            .retire_buckets(&store.inner.epoch, retired);
        store.inner.epoch.protect_and_drain(&slot_id);
        let stats = store.inner.index.stats();
        assert_eq!(stats.overflow_buckets, 0);
        assert_eq!(stats.pending_reclaim_overflow_buckets, 0);
        assert_eq!(stats.reclaimed_overflow_buckets, 1);

        // `slot_expired` points into the freed overflow bucket; with `refreshed = true`,
        // `try_update_after_alloc` must not dereference it and must return `false`.
        assert!(!store.inner.try_update_after_alloc(
            slot_expired,
            Address::new(6, 64),
            true,
            || hash_expired,
        ));
        assert!(store.inner.index.find(hash_expired).is_none());

        // `slot_live` is still present with its expected entry; re-resolving succeeds.
        assert!(
            store
                .inner
                .try_update_after_alloc(slot_live, Address::new(6, 128), true, || hash_live)
        );
        assert_eq!(
            store.inner.index.find(hash_live).unwrap().entry.address(),
            Address::new(6, 128)
        );

        store.inner.epoch.release(slot_id);
    }

    #[test]
    fn cpr_gate_and_routed_locks_survive_4096_8192_and_u32_max_versions() {
        let store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
            index_buckets: 64,
            log: LogConfig {
                page_bits: 16,
                memory_pages: 16,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        });
        let slot = store.inner.epoch.reserve_helper().unwrap();
        store.inner.epoch.protect_and_drain(&slot);

        // Write a resident key at version 1 (older than 4096 and 8191 checkpoints later).
        let mut old_key_op = Increment(11);
        let old_hash = old_key_op.key_hash();
        let rest_v1 = OpMode {
            phase: Phase::Rest,
            plain: true,
            version: 1,
            holds_old: false,
        };
        assert!(matches!(
            store.inner.internal_rmw::<true, false, _>(
                &slot,
                &mut old_key_op,
                rest_v1,
                #[cfg(feature = "stats")]
                &mut 0
            ),
            Outcome::Done(Status::Ok)
        ));
        let old_addr = store.inner.index.find(old_hash).unwrap().entry.address();

        // Advance `cpr_start_tail` past the old record, simulating a later checkpoint start.
        let prepare_tail = store.inner.hlog.tail();
        store.inner.cpr_start_tail.store(prepare_tail);

        let locks = Box::into_raw(Box::new(CheckpointLocks::new(64)));
        store.inner.checkpoint_locks.store(locks, Ordering::Release);

        let missing_hash = Increment(99).key_hash();
        for v in [4095u32, 4096, 4097, 4098, 8191, 8192, 8193, u32::MAX] {
            let v_next = v.wrapping_add(1);
            let prepare = OpMode {
                phase: Phase::Prepare,
                plain: false,
                version: v,
                holds_old: false,
            };
            let in_progress = OpMode {
                phase: Phase::InProgress,
                plain: false,
                version: v_next,
                holds_old: false,
            };
            let wait_pending = OpMode {
                phase: Phase::WaitPending,
                plain: false,
                version: v_next,
                holds_old: false,
            };

            // Both the absent key (`Address::INVALID`) and the ancient v1 resident key
            // must classify as `EntryVersion::Prior`, never trigger spurious `Shift` in
            // PREPARE, and always enforce `CheckpointLocks` + `ForceRcu` in IN_PROGRESS / WAIT_PENDING.
            for (hash, entry) in [(missing_hash, Address::INVALID), (old_hash, old_addr)] {
                let latest = store
                    .inner
                    .latest_version(entry, store.inner.hlog.head.load());
                assert_eq!(latest, EntryVersion::Prior, "v={v}");

                let (gate, old_guard) = store.inner.cpr_gate(prepare, hash, latest);
                assert_eq!(gate, Gate::Normal, "PREPARE must not shift at v={v}");

                // While old_lock is held by `old_guard`, v+1 writers must RetryLater.
                let (ip_gate, _) = store.inner.cpr_gate(in_progress, hash, latest);
                assert_eq!(
                    ip_gate,
                    Gate::RetryLater,
                    "IN_PROGRESS must respect old_lock at v={v}"
                );
                let (wp_gate, _) = store.inner.cpr_gate(wait_pending, hash, latest);
                assert_eq!(
                    wp_gate,
                    Gate::RetryLater,
                    "WAIT_PENDING must respect old_lock at v={v}"
                );

                // Releasing old_guard lets v+1 proceed with ForceRcu (never in-place).
                drop(old_guard);
                let (ip_gate, new_guard) = store.inner.cpr_gate(in_progress, hash, latest);
                assert_eq!(
                    ip_gate,
                    Gate::ForceRcu,
                    "IN_PROGRESS must ForceRcu at v={v}"
                );
                drop(new_guard);
                let (wp_gate, _) = store.inner.cpr_gate(wait_pending, hash, latest);
                assert_eq!(
                    wp_gate,
                    Gate::ForceRcu,
                    "WAIT_PENDING must ForceRcu at v={v}"
                );
            }

            // Evicted in-checkpoint entry does NOT shift while global state is still in
            // PREPARE (no v+1 writer can exist yet), and shifts once global state reaches IN_PROGRESS.
            store.inner.state.store(SystemState {
                action: crate::core::state::Action::CheckpointFull,
                phase: Phase::Prepare,
                version: v,
                generation: 1,
            });
            assert!(!store.inner.entry_requires_shift(EntryVersion::Evicted, v));
            store.inner.state.store(SystemState {
                action: crate::core::state::Action::CheckpointFull,
                phase: Phase::InProgress,
                version: v_next,
                generation: 1,
            });
            assert!(store.inner.entry_requires_shift(EntryVersion::Evicted, v));
            assert!(EntryVersion::Evicted.is_older_than(v_next));
            // In-checkpoint entry stamped with v vs v+1 matches exact dual-version semantics.
            assert!(
                !store
                    .inner
                    .entry_requires_shift(EntryVersion::Resident(v & 0x1FFF), v)
            );
            assert!(
                store
                    .inner
                    .entry_requires_shift(EntryVersion::Resident(v_next & 0x1FFF), v)
            );
            assert!(EntryVersion::Resident(v & 0x1FFF).is_older_than(v_next));
            assert!(!EntryVersion::Resident(v_next & 0x1FFF).is_older_than(v_next));
        }
        store.inner.state.store(SystemState::rest(1));

        store
            .inner
            .checkpoint_locks
            .store(std::ptr::null_mut(), Ordering::Release);
        // SAFETY: No operation retains a lock and this test owns the allocation.
        unsafe { drop(Box::from_raw(locks)) };
        store.inner.epoch.release(slot);
    }
}
