//! Configuration for [`ColdIndex`](super::ColdIndex).

use crate::common::epoch::MAX_SLOTS;
use crate::device::DeviceOptions;
use crate::log::LogConfig;

/// Configuration for opening a disk-backed [`ColdIndex`](super::ColdIndex).
#[derive(Clone, Debug)]
pub struct ColdIndexConfig {
    pub index_buckets: u64,
    pub log: LogConfig,
    pub device: DeviceOptions,
    pub max_sessions: usize,
}

impl Default for ColdIndexConfig {
    fn default() -> Self {
        Self {
            index_buckets: 1024,
            log: LogConfig::default(),
            device: DeviceOptions::default(),
            max_sessions: MAX_SLOTS,
        }
    }
}
