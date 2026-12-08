//! Multi-tier hot/cold storage layer: disk-backed [`cold_index`],
//! [`cold_store`], and the two-tier [`f2`] engine.

pub mod cold_index;
pub mod cold_store;
pub mod f2;

pub use cold_index::{
    ColdIndex, ColdIndexConfig, ColdIndexEntry, ColdIndexOutcome, ColdIndexResult,
    ColdIndexSession, ColdIndexUpdate,
};
pub use cold_store::{ColdStore, ColdStoreConfig, ColdStoreSession};
pub use f2::{
    DEFAULT_LAZY_COMPACTION_WAIT, DEFAULT_MAX_COMPLETED_SESSIONS, F2CheckpointPhase,
    F2CompactionOptions, F2Config, F2EpochDiagnostics, F2IndexDistribution, F2Kv, F2Session,
    PausedF2Session,
};
