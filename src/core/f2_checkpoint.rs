//! Quiescent checkpoints of the hot log, cold data log, and cold index.

use super::{Address, F2Kv, F2KvCore, Guid, Key, Status, Value};
use crate::core::auto_compact::AutoCompactionConfig;
use crate::core::checkpoint::{
    CheckpointDirs, Decoder, Encoder, IndexMetadata, LogMetadata, write_durable,
};
use crate::core::cold_store::ColdStore;
use crate::core::device::{
    DEFAULT_MAX_PENDING_IOS, DeviceOptions, IoBackend, validate_device_params,
};
use crate::core::hlog::{HybridLog, LogConfig};
use crate::core::{FasterKv, ReadCacheConfig, StoreConfig};
use std::collections::{BTreeMap, VecDeque};
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex, RwLock};

const MAGIC: u64 = 0x5241_5354_4552_4632; // "RASTERF2"
const FORMAT: u64 = 1;
/// Maximum number of completed sessions retained per checkpoint epoch.
pub(crate) const MAX_COMPLETED_SESSIONS: usize = 1024;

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
    /// Enable unbuffered direct I/O (`O_DIRECT` on Linux) on F2 `FileDevice`s.
    pub direct: bool,
    /// log2 of segment file size in bytes for F2 `FileDevice`s (range `9..=62`).
    pub segment_bits: u32,
    /// Number of I/O worker threads per F2 `FileDevice` (range `1..=256`).
    pub io_threads: usize,
    /// Asynchronous I/O backend for F2 storage devices. Default: `IoBackend::ThreadPool`.
    pub io_backend: IoBackend,
    /// Maximum concurrent in-flight async reads per underlying store (`0` disables throttling).
    pub max_pending_ios: usize,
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
    pub(super) resumable: BTreeMap<Guid, u64>,
}

impl Default for SessionHistory {
    fn default() -> Self {
        Self {
            completed: BTreeMap::new(),
            order: VecDeque::new(),
            next_seq: 0,
            max_completed: MAX_COMPLETED_SESSIONS,
            resumable: BTreeMap::new(),
        }
    }
}

impl SessionHistory {
    pub(super) fn record(&mut self, guid: Guid, serial: u64) {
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

    fn snapshot_completed(&self) -> BTreeMap<Guid, u64> {
        self.completed
            .iter()
            .map(|(&guid, &(serial, _))| (guid, serial))
            .collect()
    }

    fn clear_completed(&mut self) {
        self.completed.clear();
        self.order.clear();
    }
}

pub(super) struct Persistence {
    root: PathBuf,
    pub(super) sessions: Mutex<SessionHistory>,
    retained_floor: RwLock<Option<RetainedFloor>>,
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
        if !config.hot_index_buckets.is_power_of_two() || config.hot_index_buckets > i32::MAX as u64
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid hot index bucket count",
            ));
        }
        validate_device_params(config.segment_bits, config.io_threads)?;
        if let Some(compaction) = config.hot_compaction {
            compaction.validate()?;
        }
        if let Some(compaction) = config.cold_compaction {
            compaction.validate()?;
        }
        let (root, hot_path, cold) = open_directories(&config)?;
        let hot_memory_only = hot_path.is_none();
        let (persistence, ready, hot) = match hot_path {
            Some(hot_dir) => {
                let persistence = Persistence {
                    root,
                    sessions: Mutex::default(),
                    retained_floor: RwLock::new(None),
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
                    log: config.hot_log,
                    read_cache: config.hot_read_cache,
                    ..StoreConfig::default()
                })?;
                // Memory-only hot tier cannot recover a fold-over hot log, so it
                // starts ready unconditionally even if `root` contains a prior catalog.
                (None, true, hot)
            }
        };
        let cold = ColdStore::open_with_options(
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
            },
            config.cold_log,
            DeviceOptions {
                pre_allocate: config.cold_pre_allocate,
                direct: config.direct,
                segment_bits: config.segment_bits,
                io_threads: config.io_threads,
                io_backend: config.io_backend,
                max_pending_ios: config.max_pending_ios,
            },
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
        let p = self.persistent.as_mut().ok_or(Status::InvalidArgument)?;
        let path = p.catalog();
        let old = Catalog::read(&path)?;
        let hot_token = checkpoint_hot(&self.hot)?;
        let cold_token = self.cold.checkpoint()?;
        let cold_index_token = self.cold.paired_index_token(cold_token)?;
        let hot_dirs = self.hot.dirs.as_ref().expect("persistent hot directories");
        let cold_dirs = self
            .cold
            .data_store()
            .dirs
            .as_ref()
            .expect("persistent cold directories");
        let cold_index = self.cold.cold_index();
        let hot = Component::read(hot_dirs, &self.hot.hlog, hot_token)?;
        let cold = Component::read(cold_dirs, &self.cold.data_store().hlog, cold_token)?;
        let index = Component::read(
            cold_index.checkpoint_dirs(),
            cold_index.log(),
            cold_index_token,
        )?;
        for (component, dirs, log) in [
            (hot, hot_dirs, &self.hot.hlog),
            (cold, cold_dirs, &self.cold.data_store().hlog),
            (index, cold_index.checkpoint_dirs(), cold_index.log()),
        ] {
            if component.begin != log.begin.load() || component.end != log.tail() {
                return Err(Status::Corruption);
            }
            log.sync_device().map_err(|_| Status::IoError)?;
            sync_checkpoint_dirs(dirs, &p.root).map_err(|_| Status::IoError)?;
        }
        let token = Guid::new();
        let catalog = Catalog {
            current: Generation {
                token,
                hot,
                cold,
                index,
                sessions: p.sessions.get_mut().unwrap().snapshot_completed(),
            },
            previous: old.map(|catalog| catalog.current),
        };
        catalog.write(&path)?;
        p.sessions.get_mut().unwrap().clear_completed();
        *p.retained_floor.get_mut().unwrap() = Some(RetainedFloor::from_catalog(&catalog));
        self.reclaim_retired_checkpoints(&catalog);
        self.try_truncate_logs();
        Ok(token)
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

        let hot_dirs = self.hot.dirs.as_ref().expect("persistent hot directories");
        let cold_dirs = self
            .cold
            .data_store()
            .dirs
            .as_ref()
            .expect("persistent cold directories");
        let index_dirs = self.cold.cold_index().checkpoint_dirs();
        generation.hot.verify(hot_dirs, &self.hot.hlog)?;
        generation
            .cold
            .verify(cold_dirs, &self.cold.data_store().hlog)?;
        generation
            .index
            .verify(index_dirs, self.cold.cold_index().log())?;
        if self.cold.paired_index_token(generation.cold.token)? != generation.index.token {
            return Err(Status::Corruption);
        }

        p.recovering = true;
        self.hot
            .recover(generation.hot.token, generation.hot.token)?;
        self.cold.recover(generation.cold.token)?;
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
        *p.retained_floor.get_mut().unwrap() = Some(RetainedFloor::from_catalog(&active_catalog));
        let sessions = generation.sessions.keys().copied().collect();
        let history = p.sessions.get_mut().unwrap();
        history.resumable = generation.sessions;
        history.clear_completed();
        self.ready = true;
        self.reclaim_retired_checkpoints(&active_catalog);
        self.try_truncate_logs();
        Ok(sessions)
    }

    pub(super) fn checkpoint_floor(&self) -> [Address; 3] {
        self.persistent
            .as_ref()
            .and_then(|p| *p.retained_floor.read().unwrap())
            .map_or([Address::MAX; 3], RetainedFloor::as_array)
    }

    fn reclaim_retired_checkpoints(&self, catalog: &Catalog) {
        let hot_dirs = self.hot.dirs.as_ref().expect("persistent hot directories");
        let cold_dirs = self
            .cold
            .data_store()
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

fn prune_checkpoint_dirs(dirs: &CheckpointDirs, current: Guid, previous: Option<Guid>) {
    for child in ["index-checkpoints", "cpr-checkpoints"] {
        let Ok(entries) = fs::read_dir(dirs.root.join(child)) else {
            continue;
        };
        for entry in entries.flatten() {
            if !entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                continue;
            }
            let file_name = entry.file_name();
            let Some(name) = file_name.to_str() else {
                continue;
            };
            let Some(token) = Guid::parse(name) else {
                continue;
            };
            if name != token.to_string() {
                continue;
            }
            if token != current && previous != Some(token) {
                let _ = fs::remove_dir_all(entry.path());
            }
        }
    }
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
                *completed.lock().unwrap() = status;
            })),
        )
        .ok_or(Status::IoError)?;
    session.complete_pending(true);
    let status = *result.lock().unwrap();
    if status == Status::Ok {
        Ok(token)
    } else {
        Err(status)
    }
}

fn sync_checkpoint_dirs(dirs: &CheckpointDirs, root: &Path) -> io::Result<()> {
    for child in ["index-checkpoints", "cpr-checkpoints"] {
        fs::File::open(dirs.root.join(child))?.sync_all()?;
    }
    for dir in dirs
        .root
        .ancestors()
        .take_while(|dir| dir.starts_with(root))
    {
        fs::File::open(dir)?.sync_all()?;
    }
    if let Some(parent) = root.parent() {
        fs::File::open(parent)?.sync_all()?;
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
        let index = IndexMetadata::read(&dirs.index(token)).map_err(read_error)?;
        let log = LogMetadata::read(&dirs.log(token)).map_err(read_error)?;
        if log.use_snapshot_file
            || index.version != log.version
            || index.checkpoint_start_address != log.final_address
            || log.flushed_address < log.final_address
        {
            return Err(Status::Corruption);
        }
        Ok(Self {
            token,
            version: index.version.into(),
            page_bits: hlog.page_size().trailing_zeros().into(),
            begin: index.log_begin_address,
            end: log.final_address,
        })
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
        for _ in 0..input.u64()? {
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
        let bytes = match fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(read_error(error)),
        };
        let mut input = Decoder::new(&bytes);
        let decoded = (|| {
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
        write_durable(path, &output.into_bytes()).map_err(|_| Status::IoError)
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
        let catalog = Catalog::read(&store.persistent.as_ref().unwrap().catalog())
            .unwrap()
            .unwrap();
        let cold_dir = store.cold.data_store().dirs.as_ref().unwrap();
        fs::write(
            cold_dir
                .index(catalog.current.cold.token)
                .join("cold-index-token"),
            catalog.previous.unwrap().index.token.0.to_le_bytes(),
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
        let catalog = Catalog::read(&store.persistent.as_ref().unwrap().catalog())
            .unwrap()
            .unwrap();
        let path = store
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
            if cut > store.hot.hlog.begin.load() {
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
            if cut > store.hot.hlog.begin.load() {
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
        let cat1 = Catalog::read(&store.persistent.as_ref().unwrap().catalog())
            .unwrap()
            .unwrap();
        let g1 = cat1.current;

        let second = store.checkpoint().unwrap();
        let cat2 = Catalog::read(&store.persistent.as_ref().unwrap().catalog())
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
        let cat3 = Catalog::read(&store.persistent.as_ref().unwrap().catalog())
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
            if cut > rc_store.hot.hlog.begin.load() {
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
        assert_eq!(lazy.hot.hlog.allocated_frames(), 2);
        assert_eq!(
            lazy.hot.read_cache.as_ref().unwrap().log.allocated_frames(),
            2
        );
        assert_eq!(lazy.cold.data_store().hlog.allocated_frames(), 2);
        assert_eq!(lazy.cold.cold_index().log().allocated_frames(), 2);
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
        assert_eq!(eager.hot.hlog.allocated_frames(), 8);
        assert_eq!(
            eager
                .hot
                .read_cache
                .as_ref()
                .unwrap()
                .log
                .allocated_frames(),
            8
        );
        assert_eq!(eager.cold.data_store().hlog.allocated_frames(), 8);
        assert_eq!(eager.cold.cold_index().log().allocated_frames(), 8);
        drop(eager);
        let _ = fs::remove_dir_all(&eager_root);
    }
}
