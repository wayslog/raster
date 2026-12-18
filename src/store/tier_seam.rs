//! Narrow `pub(crate)` seam exposing invariant-preserving operations on
//! [`FasterKv`] and [`FasterKvCore`] to `tier::*` without
//! leaking internal fields.
use super::checkpoint_dirs::CheckpointDirs;
use super::cpr::{ExtraSessions, SessionLogCallback};
use super::session::Session;
use super::session::admit::AdmitErr;
use super::{FasterKv, FasterKvCore, MAX_CONFIGURABLE_SLOTS, StoreConfig};
use crate::common::epoch::LightEpoch;
use crate::device::{Device, NullDevice, open_device};
use crate::index::{IndexBucketFormat, RetiredBuckets};
use crate::log::HybridLog;
use crate::types::address::Address;
use crate::types::guid::Guid;
use crate::types::kv::{Key, Value};
use crate::types::status::Status;
use std::sync::Arc;

impl<K: Key, V: Value> FasterKv<K, V> {
    #[inline(always)]
    pub(crate) fn core(&self) -> &FasterKvCore<K, V> {
        &self.inner
    }

    #[inline(always)]
    pub(crate) fn hlog(&self) -> &HybridLog {
        &self.inner.hlog
    }

    #[inline(always)]
    pub(crate) fn epoch(&self) -> &LightEpoch {
        &self.inner.epoch
    }

    #[inline(always)]
    pub(crate) fn user_slot_capacity(&self) -> usize {
        self.inner.epoch.user_slot_capacity()
    }

    #[inline(always)]
    pub(crate) fn index_buckets(&self) -> u64 {
        self.inner.index.buckets()
    }

    #[inline(always)]
    pub(crate) fn maintenance_budget(&self) -> u64 {
        self.inner.maintenance.budget
    }

    #[inline(always)]
    pub(crate) fn checkpoint_dirs(&self) -> Option<&CheckpointDirs> {
        self.inner.dirs.as_ref()
    }

    pub(crate) fn pending_index_floor(&self) -> Address {
        self.inner
            .cold_blocks
            .as_ref()
            .map_or(Address::MAX, |cache| cache.pending_floor())
    }

    pub(crate) fn defer_cold_index_truncate_to(&self, target: Address) {
        if let Some(cache) = &self.inner.cold_blocks {
            cache.defer_truncate_to(target);
        }
    }

    /// Reconciles `hlog.begin` against the oldest entry still present in the
    /// in-memory hash index (used by `ColdIndex::reclaim_prefix` in tests).
    #[cfg(test)]
    pub(crate) fn reconcile_begin_from_index(&self) {
        let head = self.inner.hlog.safe_head();
        let begin = self.inner.index.table().oldest_entry(head);
        self.inner.hlog.begin.monotonic_update(begin);
    }

    /// Monotonically advances `hlog.begin` without touching the in-memory hash
    /// index (used by `F2Kv` cold-data compaction, where `ColdIndex` owns the
    /// index entries).
    pub(crate) fn advance_begin_monotonic(&self, until: Address) -> bool {
        self.inner.hlog.begin.monotonic_update(until)
    }

    /// Atomically bumps `truncations` before advancing `hlog.begin` to `until`,
    /// collects expired index chunks inside `with_epoch`, and returns retired
    /// overflow buckets for the caller to retire via [`Self::retire_index_buckets`].
    pub(crate) fn advance_begin_and_collect_index(
        &self,
        until: Address,
        with_epoch: impl FnOnce(&mut dyn FnMut()),
    ) -> RetiredBuckets {
        self.inner
            .advance_begin_and_collect_index(until, with_epoch)
    }

    /// Schedules epoch-safe reclamation of overflow buckets retired by
    /// [`Self::advance_begin_and_collect_index`].
    pub(crate) fn retire_index_buckets(&self, retired: RetiredBuckets) {
        self.inner.retire_index_buckets(retired);
    }

    /// Opens a `FasterKv` configured as `ColdIndex::store_` (`ColdLogIndexHashBucket`:
    /// 8 entries per 64B bucket, 3-bit tags, no overflow pointer on disk).
    pub(crate) fn open_cold_index_store(mut config: StoreConfig) -> std::io::Result<Self> {
        if !config.index_buckets.is_power_of_two() || config.index_buckets > i32::MAX as u64 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "index_buckets must be a power of two in 1..=i32::MAX",
            ));
        }
        if config.max_sessions > MAX_CONFIGURABLE_SLOTS {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "max_sessions exceeds MAX_CONFIGURABLE_SLOTS",
            ));
        }
        config.log.validate()?;
        config.device.validate()?;
        if config.checkpoint_dir.is_none() {
            config.checkpoint_dir = config.filepath.clone();
        }
        let device: Arc<dyn Device> = match config.filepath.as_ref() {
            Some(path) => open_device(path, config.device)?,
            None => Arc::new(NullDevice),
        };
        let read_cache = config.read_cache;
        Ok(Self::with_options(
            config,
            device,
            read_cache,
            IndexBucketFormat::Cold8NoOverflow,
            None,
        ))
    }

    pub(crate) fn with_device_cold_index_store(
        config: StoreConfig,
        device: Arc<dyn Device>,
    ) -> Self {
        let read_cache = config.read_cache;
        Self::with_options(
            config,
            device,
            read_cache,
            IndexBucketFormat::Cold8NoOverflow,
            None,
        )
    }

    /// Opens a `FasterKv` configured as `ColdStore::data` (whose hash index is
    /// externally owned by `ColdIndex` of size `cold_index_buckets`, writing only
    /// outer `IndexMetadata` without `ht.dat` / `ofb.dat`).
    pub(crate) fn open_cold_data_store(
        mut config: StoreConfig,
        cold_index_buckets: u64,
    ) -> std::io::Result<Self> {
        config.log.validate()?;
        config.device.validate()?;
        if config.checkpoint_dir.is_none() {
            config.checkpoint_dir = config.filepath.clone();
        }
        let device: Arc<dyn Device> = match config.filepath.as_ref() {
            Some(path) => open_device(path, config.device)?,
            None => Arc::new(NullDevice),
        };
        let read_cache = config.read_cache;
        Ok(Self::with_options(
            config,
            device,
            read_cache,
            IndexBucketFormat::Hot7PlusOverflow,
            Some(cold_index_buckets),
        ))
    }

    pub(crate) fn with_device_cold_data_store(
        config: StoreConfig,
        device: Arc<dyn Device>,
        cold_index_buckets: u64,
    ) -> Self {
        let read_cache = config.read_cache;
        Self::with_options(
            config,
            device,
            read_cache,
            IndexBucketFormat::Hot7PlusOverflow,
            Some(cold_index_buckets),
        )
    }

    /// Starts a full CPR checkpoint with an explicit `token`, optional excluded
    /// driver session GUID, and optional extra persisted user sessions.
    pub(crate) fn start_checkpoint_with_token(
        &self,
        explicit_token: Option<Guid>,
        excluded_driver_guid: Option<Guid>,
        extra_sessions: Vec<(Guid, u64)>,
        index: Option<super::cpr::IndexCallback>,
        log: Option<super::cpr::LogCallback>,
    ) -> Option<Guid> {
        self.inner.start_checkpoint_full_options(
            explicit_token,
            excluded_driver_guid,
            extra_sessions,
            index,
            log,
            None,
            None,
        )
    }

    /// Drives a full CPR checkpoint on this store to completion, returning its
    /// token or cleaning up partial directories on failure.
    #[allow(dead_code)]
    pub(crate) fn run_cpr_checkpoint_blocking(
        &self,
        make_session_log: impl FnOnce(Option<Guid>) -> Option<SessionLogCallback>,
        start_hook: impl FnOnce(Option<Guid>, &mut dyn FnMut() -> Option<Guid>) -> Option<Guid>,
    ) -> Result<Guid, Status> {
        self.inner.run_cpr_checkpoint_blocking_with_token(
            None,
            ExtraSessions::default(),
            make_session_log,
            start_hook,
        )
    }

    pub(crate) fn run_cpr_checkpoint_blocking_with_token(
        &self,
        explicit_token: Option<Guid>,
        extra_sessions: ExtraSessions,
        make_session_log: impl FnOnce(Option<Guid>) -> Option<SessionLogCallback>,
        start_hook: impl FnOnce(Option<Guid>, &mut dyn FnMut() -> Option<Guid>) -> Option<Guid>,
    ) -> Result<Guid, Status> {
        self.inner.run_cpr_checkpoint_blocking_with_token(
            explicit_token,
            extra_sessions,
            make_session_log,
            start_hook,
        )
    }

    pub(crate) fn try_start_session_with_guid_serial_result(
        &self,
        guid: Guid,
        serial: u64,
    ) -> Result<Session<'_, K, V>, AdmitErr> {
        Session::try_new_result(&self.inner, guid, serial)
    }

    #[cfg(test)]
    pub(crate) fn oldest_index_entry(&self, upper: Address) -> Address {
        self.inner.index.table().oldest_entry(upper)
    }

    #[cfg(test)]
    pub(crate) fn find_index_address(&self, hash: u64) -> Option<Address> {
        self.inner.index.find(hash).map(|s| s.entry.address())
    }

    #[cfg(test)]
    pub(crate) fn read_cache_allocated_frames(&self) -> Option<u64> {
        self.inner
            .read_cache
            .as_ref()
            .map(|rc| rc.log.allocated_frames())
    }

    #[cfg(test)]
    pub(crate) fn set_state_for_test(&self, state: super::state::SystemState) {
        self.inner.state.store(state);
    }
}

impl<K: Key, V: Value> FasterKvCore<K, V> {
    #[inline(always)]
    pub(crate) fn hlog(&self) -> &HybridLog {
        &self.hlog
    }

    #[cfg(test)]
    #[inline(always)]
    pub(crate) fn hlog_mut(&mut self) -> &mut HybridLog {
        &mut self.hlog
    }

    #[inline(always)]
    pub(crate) fn epoch(&self) -> &LightEpoch {
        &self.epoch
    }

    #[inline(always)]
    pub(crate) fn has_read_cache(&self) -> bool {
        self.read_cache.is_some()
    }

    #[cfg(feature = "stats")]
    #[inline(always)]
    pub(crate) fn stats_counters(&self) -> &crate::stats::StoreStatsCounters {
        &self.stats
    }
}
