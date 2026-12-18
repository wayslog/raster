//! A disk-backed index of record-chain heads, stored in a nested [`FasterKv`].

mod chunk;
pub mod config;
mod session;

pub use chunk::{ColdIndexEntry, ColdIndexOutcome, ColdIndexResult, ColdIndexUpdate};
pub use config::ColdIndexConfig;
pub use session::ColdIndexSession;

use crate::common::epoch::EpochDiagnostics;
use crate::device::Device;
use crate::store::checkpoint_dirs::CheckpointDirs;
use crate::store::cpr::{IndexCallback, LogCallback};
use crate::store::recovery::RecoveryInfo;
use crate::store::{FasterKv, Status, StoreConfig};
use crate::types::guid::Guid;
use chunk::{Chunk, ChunkKey};
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub struct ColdIndex {
    store: FasterKv<ChunkKey, Chunk>,
    #[cfg(feature = "stats")]
    stats: Arc<crate::stats::IndexOpCounters>,
}

fn validate_buckets(buckets: u64) -> io::Result<()> {
    if !buckets.is_power_of_two() || buckets > i32::MAX as u64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cold index bucket count must be a power of two below 2^31",
        ));
    }
    Ok(())
}

impl ColdIndex {
    /// Opens the index's own log (`log.log0..N`) and checkpoint directories
    /// directly beneath `root` (matching C++ `ColdIndex` `<cold_root>/cold-index/`).
    pub fn open(root: impl AsRef<Path>, config: ColdIndexConfig) -> io::Result<Self> {
        validate_buckets(config.index_buckets)?;
        let root = root.as_ref().to_path_buf();
        Ok(Self {
            store: FasterKv::open_cold_index_store(StoreConfig {
                index_buckets: config.index_buckets,
                filepath: Some(root.clone()),
                checkpoint_dir: Some(root),
                device: config.device,
                max_sessions: config.max_sessions,
                log: config.log,
                ..StoreConfig::default()
            })?,
            #[cfg(feature = "stats")]
            stats: Arc::default(),
        })
    }

    /// Crate-internal test and fault-injection seam allowing a custom [`Device`]
    /// to back the cold index log without exposing custom devices publicly.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn with_device(
        config: ColdIndexConfig,
        checkpoint_dir: Option<PathBuf>,
        device: Arc<dyn Device>,
    ) -> io::Result<Self> {
        validate_buckets(config.index_buckets)?;
        Ok(Self {
            store: FasterKv::with_device_cold_index_store(
                StoreConfig {
                    index_buckets: config.index_buckets,
                    filepath: None,
                    checkpoint_dir,
                    device: config.device,
                    max_sessions: config.max_sessions,
                    log: config.log,
                    ..StoreConfig::default()
                },
                device,
            ),
            #[cfg(feature = "stats")]
            stats: Arc::default(),
        })
    }

    pub(crate) fn checkpoint_dirs(&self) -> &CheckpointDirs {
        self.store
            .checkpoint_dirs()
            .expect("cold index checkpoint directories")
    }

    /// Prunes retired cold-index checkpoint directories, keeping `keep` and any
    /// currently in-flight checkpoint. Returns the number of unique checkpoint
    /// tokens removed.
    pub fn prune_checkpoints_except(&self, keep: &[Guid]) -> io::Result<usize> {
        self.store.prune_checkpoints_except(keep)
    }

    pub(crate) fn pending_read_floor(&self) -> crate::types::address::Address {
        self.store.pending_index_floor()
    }

    pub(crate) fn defer_truncate_to(&self, target: crate::types::address::Address) {
        self.store.defer_cold_index_truncate_to(target);
    }

    pub(crate) fn log(&self) -> &crate::log::HybridLog {
        self.store.hlog()
    }

    pub(crate) fn epoch_user_capacity(&self) -> usize {
        self.store.user_slot_capacity()
    }

    pub(crate) fn epoch_diagnostics(&self, min_lag: u64) -> EpochDiagnostics {
        self.store.epoch_diagnostics(min_lag)
    }

    pub(crate) fn pending_phase_sessions(&self) -> Vec<Guid> {
        self.store.pending_phase_sessions()
    }

    pub(crate) fn try_start_session_with_guid_result(
        &self,
        guid: Guid,
    ) -> Result<ColdIndexSession<'_>, crate::store::session::admit::AdmitErr> {
        let session = self
            .store
            .try_start_session_with_guid_serial_result(guid, 0)?;
        Ok(ColdIndexSession {
            session,
            mask: self.store.index_buckets() - 1,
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
        self.store.reconcile_begin_from_index();
    }

    pub fn try_start_session(&self) -> Option<ColdIndexSession<'_>> {
        Some(ColdIndexSession {
            session: self.store.try_start_session()?,
            mask: self.store.index_buckets() - 1,
            #[cfg(feature = "stats")]
            stats: self.cold_stats().clone(),
        })
    }

    pub fn continue_session(&self, guid: Guid) -> Option<(ColdIndexSession<'_>, u64)> {
        let (session, serial) = self.store.continue_session(guid)?;
        Some((
            ColdIndexSession {
                session,
                mask: self.store.index_buckets() - 1,
                #[cfg(feature = "stats")]
                stats: self.cold_stats().clone(),
            },
            serial,
        ))
    }

    #[cfg(feature = "stats")]
    fn cold_stats(&self) -> &Arc<crate::stats::IndexOpCounters> {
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
    pub fn stats(&self) -> crate::stats::ColdIndexOpStats {
        self.cold_stats().snapshot_cold_index(self.store.stats())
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

    pub(crate) fn start_checkpoint_with_token(
        &self,
        explicit_token: Option<Guid>,
        excluded_driver_guid: Option<Guid>,
        extra_sessions: Vec<(Guid, u64)>,
        index: Option<IndexCallback>,
        log: Option<LogCallback>,
    ) -> Option<Guid> {
        self.store.start_checkpoint_with_token(
            explicit_token,
            excluded_driver_guid,
            extra_sessions,
            index,
            log,
        )
    }

    pub(crate) fn run_cpr_checkpoint_blocking_with_token(
        &self,
        explicit_token: Option<Guid>,
        start_hook: impl FnOnce(Option<Guid>, &mut dyn FnMut() -> Option<Guid>) -> Option<Guid>,
    ) -> Result<Guid, Status> {
        self.store.run_cpr_checkpoint_blocking_with_token(
            explicit_token,
            Default::default(),
            |_| None,
            start_hook,
        )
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

#[cfg(test)]
mod tests;
