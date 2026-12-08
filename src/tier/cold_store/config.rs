//! Configuration for [`ColdStore`](super::ColdStore).

use crate::common::epoch::MAX_SLOTS;
use crate::device::DeviceOptions;
use crate::log::LogConfig;

/// Configuration for opening a disk-indexed [`ColdStore`](super::ColdStore).
#[derive(Clone, Debug)]
pub struct ColdStoreConfig {
    pub index_buckets: u64,
    pub index_log: LogConfig,
    pub index_device: DeviceOptions,
    pub data_log: LogConfig,
    pub data_device: DeviceOptions,
    pub max_sessions: usize,
}

impl Default for ColdStoreConfig {
    fn default() -> Self {
        Self {
            index_buckets: 1024,
            index_log: LogConfig::default(),
            index_device: DeviceOptions::default(),
            data_log: LogConfig::default(),
            data_device: DeviceOptions::default(),
            max_sessions: MAX_SLOTS,
        }
    }
}
