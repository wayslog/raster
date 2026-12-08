//! F2 TOML configuration parsing (temporary until Phase 5 moves this into `tier::f2::config`).
use super::f2::{DEFAULT_MAX_COMPLETED_SESSIONS, F2Config};
use crate::store::StoreConfig;
pub use crate::store::toml_config::ConfigError;
use crate::store::toml_config::{
    CacheTable, HlogTable, IndexTable, StoreTomlFile, TomlIoBackend, compaction_config,
    default_io_backend, default_io_threads, default_max_open_segments, default_max_pending_ios,
    default_max_sessions, default_segment_bits, index_buckets, invalid, log_config,
    mutable_fraction, validate_device,
};
use serde::Deserialize;
use std::path::{Path, PathBuf};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct F2File {
    f2: F2Tables,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct F2Tables {
    filepath: PathBuf,
    #[serde(default)]
    direct: bool,
    #[serde(default = "default_segment_bits")]
    segment_bits: u32,
    #[serde(default = "default_io_threads")]
    io_threads: usize,
    #[serde(default = "default_io_backend")]
    io_backend: TomlIoBackend,
    #[serde(default = "default_max_pending_ios")]
    max_pending_ios: usize,
    #[serde(default = "default_max_open_segments")]
    max_open_segments: usize,
    #[serde(default = "default_max_completed_sessions")]
    max_completed_sessions: usize,
    #[serde(default = "default_max_sessions")]
    max_sessions: usize,
    hot: HotTable,
    cold: ColdTable,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct HotTable {
    filepath: String,
    checkpoint_dir: Option<PathBuf>,
    hlog: HlogTable,
    index: IndexTable,
    read_cache: Option<CacheTable>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ColdTable {
    filepath: PathBuf,
    hlog: HlogTable,
    index: ColdIndexTable,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ColdIndexTable {
    table_size: u64,
    in_mem_size_mb: u64,
    #[serde(default = "mutable_fraction")]
    mutable_fraction: f64,
    #[serde(default)]
    pre_allocate: bool,
}

fn default_max_completed_sessions() -> usize {
    DEFAULT_MAX_COMPLETED_SESSIONS
}

impl F2Config {
    /// Parses the FASTER `[f2.hot]` and `[f2.cold]` tables. Layer paths are
    /// relative to f2.filepath, and log memory sizes are in MiB. An empty
    /// `f2.hot.filepath = ""` configures a memory-only (`NullDevice`) hot tier.
    pub fn from_toml_str(text: &str) -> Result<Self, ConfigError> {
        let file: F2File = toml::from_str(text).map_err(ConfigError::Toml)?;
        let F2Tables {
            filepath,
            direct,
            segment_bits,
            io_threads,
            io_backend,
            max_pending_ios,
            max_open_segments,
            max_completed_sessions,
            max_sessions,
            hot,
            cold,
        } = file.f2;
        if filepath.as_os_str().is_empty() {
            return Err(invalid("f2.filepath must identify the storage root"));
        }
        validate_device(segment_bits, io_threads)?;
        if max_sessions > crate::store::epoch::MAX_CONFIGURABLE_SLOTS {
            return Err(invalid("max_sessions exceeds MAX_CONFIGURABLE_SLOTS"));
        }
        if hot.checkpoint_dir.is_some() {
            return Err(invalid(
                "F2 places hot checkpoints beneath the hot directory",
            ));
        }
        let hot = StoreConfig::from_parsed(StoreTomlFile {
            filepath: hot.filepath,
            checkpoint_dir: None,
            direct,
            segment_bits,
            io_threads,
            io_backend,
            max_pending_ios,
            max_open_segments,
            max_sessions,
            hlog: hot.hlog,
            index: hot.index,
            read_cache: hot.read_cache,
        })?;
        let hot_dir = hot.filepath.unwrap_or_default();
        if cold.filepath.as_os_str().is_empty() {
            return Err(invalid("f2.cold.filepath is required"));
        }
        let cold_log = log_config(cold.hlog.in_mem_size_mb, cold.hlog.mutable_fraction)?;
        Ok(Self {
            root: filepath,
            hot_dir,
            cold_dir: cold.filepath,
            hot_index_buckets: hot.index_buckets,
            cold_index_buckets: index_buckets(cold.index.table_size)?,
            hot_log: hot.log,
            cold_log,
            cold_index_log: log_config(cold.index.in_mem_size_mb, cold.index.mutable_fraction)?,
            hot_pre_allocate: hot.device.pre_allocate,
            cold_pre_allocate: cold.hlog.pre_allocate,
            cold_index_pre_allocate: cold.index.pre_allocate,
            direct,
            segment_bits,
            io_threads,
            io_backend: io_backend.into(),
            max_pending_ios,
            max_open_segments,
            max_completed_sessions,
            max_sessions,
            hot_read_cache: hot.read_cache,
            hot_compaction: hot.auto_compaction,
            cold_compaction: compaction_config(cold_log, cold.hlog.compaction)?,
        })
    }

    pub fn from_toml_file(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        Self::from_toml_str(&std::fs::read_to_string(path).map_err(ConfigError::Io)?)
    }
}
