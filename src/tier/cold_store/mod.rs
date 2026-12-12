//! Cold data operations backed by the disk-backed index and a separate hybrid log.
//!
//! The index and data sessions protect separate epochs. Each parks its epoch
//! slot between calls so a page allocation cannot pin the other log. A
//! deferred operation retains its request, serial and logical addresses.

mod checkpoint;
pub mod config;
mod contexts;
mod session;

pub use config::ColdStoreConfig;
pub use session::ColdStoreSession;

use super::cold_index::{ColdIndex, ColdIndexConfig};
use crate::common::epoch::MAX_CONFIGURABLE_SLOTS;
use crate::common::notify::PendingNotifier;
use crate::device::{Device, validate_device_params};
use crate::store::session::admit::AdmitErr;
use crate::store::{FasterKv, Status, StoreConfig};
use crate::types::guid::Guid;
use crate::types::kv::{Key, Value};
use checkpoint::InFlightColdCheckpoint;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

pub struct ColdStore<K: Key, V: Value> {
    pub(in crate::tier::cold_store) index: ColdIndex,
    pub(in crate::tier::cold_store) data: FasterKv<K, V>,
    pub(in crate::tier::cold_store) ready: bool,
    /// Tracks tokens created during an in-flight two-phase checkpoint so
    /// concurrent `prune_checkpoints_except` never deletes them between Phase 1,
    /// Phase 2, and `write_cold_index_token`.
    /// Lock order: `in_flight_ckpt -> FasterKv::checkpoint_dir_gate -> FasterKv::cpr`.
    pub(in crate::tier::cold_store) in_flight_ckpt: Mutex<InFlightColdCheckpoint>,
}

fn validate_config(config: &ColdStoreConfig) -> io::Result<()> {
    if !config.index_buckets.is_power_of_two() || config.index_buckets > i32::MAX as u64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "cold index bucket count must be a power of two below 2^31",
        ));
    }
    if config.max_sessions > MAX_CONFIGURABLE_SLOTS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "max_sessions exceeds MAX_CONFIGURABLE_SLOTS",
        ));
    }
    config.index_log.validate()?;
    validate_device_params(
        config.index_device.segment_bits,
        config.index_device.io_threads,
    )?;
    config.data_log.validate()?;
    validate_device_params(
        config.data_device.segment_bits,
        config.data_device.io_threads,
    )?;
    Ok(())
}

impl<K: Key, V: Value> ColdStore<K, V> {
    /// Opens cold data directly at `root` (`log.log0..N`, `{index,cpr}-checkpoints/<token>/`)
    /// and cold index at `root/cold-index/`, matching C++ FASTER `ColdStore` (`f2.h` / `cold_index.h:78`).
    pub fn open(root: impl AsRef<Path>, config: ColdStoreConfig) -> io::Result<Self> {
        validate_config(&config)?;
        let root = root.as_ref().to_path_buf();
        Ok(Self {
            index: ColdIndex::open(
                root.join("cold-index"),
                ColdIndexConfig {
                    index_buckets: config.index_buckets,
                    log: config.index_log,
                    device: config.index_device,
                    max_sessions: config.max_sessions,
                },
            )?,
            data: FasterKv::open_cold_data_store(
                StoreConfig {
                    // The cold index owns all record-chain heads.
                    index_buckets: 1,
                    filepath: Some(root.clone()),
                    checkpoint_dir: Some(root),
                    device: config.data_device,
                    max_sessions: config.max_sessions,
                    log: config.data_log,
                    ..StoreConfig::default()
                },
                config.index_buckets,
            )?,
            ready: true,
            in_flight_ckpt: Mutex::default(),
        })
    }

    /// Crate-internal test and fault-injection seam allowing custom [`Device`]
    /// implementations to back both the cold index and cold data logs without
    /// exposing custom devices on the public API.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn with_devices(
        config: ColdStoreConfig,
        checkpoint_root: Option<PathBuf>,
        index_device: Arc<dyn Device>,
        data_device: Arc<dyn Device>,
    ) -> io::Result<Self> {
        validate_config(&config)?;
        let index_ckpt = checkpoint_root.as_ref().map(|root| root.join("cold-index"));
        let data_ckpt = checkpoint_root;
        Ok(Self {
            index: ColdIndex::with_device(
                ColdIndexConfig {
                    index_buckets: config.index_buckets,
                    log: config.index_log,
                    device: config.index_device,
                    max_sessions: config.max_sessions,
                },
                index_ckpt,
                index_device,
            )?,
            data: FasterKv::with_device_cold_data_store(
                StoreConfig {
                    index_buckets: 1,
                    filepath: None,
                    checkpoint_dir: data_ckpt,
                    device: config.data_device,
                    max_sessions: config.max_sessions,
                    log: config.data_log,
                    ..StoreConfig::default()
                },
                data_device,
                config.index_buckets,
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
    pub fn stats(&self) -> crate::stats::ColdStoreStats {
        crate::stats::ColdStoreStats {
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
    ) -> Result<ColdStoreSession<'_, K, V>, AdmitErr> {
        if !self.ready {
            return Err(AdmitErr::Permanent(Status::Aborted));
        }
        let index = self.index.try_start_session_with_guid_result(guid)?;
        index.park_epoch();
        let data = self
            .data
            .try_start_session_with_guid_serial_result(guid, 0)?;
        data.park_epoch();
        let notifier = Arc::new(PendingNotifier::default());
        let mut index = index;
        let mut data = data;
        index.set_notifier(notifier.clone());
        data.set_notifier(notifier.clone());
        Ok(ColdStoreSession::new(index, data, notifier))
    }

    pub(crate) fn pending_phase_sessions(&self) -> Vec<Guid> {
        let (idx_drv, data_drv) = {
            let guard = self
                .in_flight_ckpt
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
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
}

#[cfg(test)]
mod tests;
