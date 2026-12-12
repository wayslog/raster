//! Configuration and TOML parsing for [`F2Kv`](super::F2Kv).

use super::checkpoint::session_history::DEFAULT_MAX_COMPLETED_SESSIONS;
use crate::common::epoch::{MAX_CONFIGURABLE_SLOTS, MAX_SLOTS};
use crate::device::{DeviceOptions, validate_device_params};
use crate::log::LogConfig;
use crate::log::read_cache::ReadCacheConfig;
use crate::store::StoreConfig;
use crate::store::auto_compact::AutoCompactionConfig;
use crate::store::toml_config::{
    CacheTable, ConfigError, HlogTable, IndexTable, StoreTomlFile, TomlIoBackend,
    compaction_config, default_io_backend, default_io_threads, default_max_open_segments,
    default_max_pending_ios, default_max_sessions, default_segment_bits, index_buckets, invalid,
    log_config, mutable_fraction, validate_device,
};
use serde::Deserialize;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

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
    /// Shared I/O and device options for F2 `FileDevice`s (`pre_allocate` is
    /// overridden per layer by `hot_pre_allocate`, `cold_pre_allocate`, and
    /// `cold_index_pre_allocate`).
    pub device: DeviceOptions,
    /// Maximum number of completed/un-resumed session serials retained per checkpoint epoch (`0` uses `DEFAULT_MAX_COMPLETED_SESSIONS.max(max_sessions)`, max [`crate::MAX_CONFIGURABLE_SLOTS`]).
    pub max_completed_sessions: usize,
    /// Maximum concurrent user session slots (`0` uses [`crate::MAX_SESSIONS`], max [`crate::MAX_CONFIGURABLE_SLOTS`]).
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
            device: DeviceOptions::default(),
            max_completed_sessions: DEFAULT_MAX_COMPLETED_SESSIONS,
            max_sessions: MAX_SLOTS,
            hot_read_cache: None,
            hot_compaction: None,
            cold_compaction: None,
        }
    }

    /// C++ FASTER `DEFAULT_F2_COMPACTION_CONFIG.hot_store`:
    /// check every 250ms, trigger at 80% of 1 GiB, compact min(20%, 256 MiB), 4 threads.
    pub fn default_hot_compaction() -> AutoCompactionConfig {
        AutoCompactionConfig {
            log_size_budget: 1 << 30,
            check_interval: Duration::from_millis(250),
            trigger_fraction: 0.8,
            compact_fraction: 0.2,
            max_compacted_bytes: 256 << 20,
            threads: 4,
        }
    }

    /// C++ FASTER `DEFAULT_F2_COMPACTION_CONFIG.cold_store`:
    /// check every 250ms, trigger at 90% of 8 GiB, compact min(10%, 1 GiB), 4 threads.
    pub fn default_cold_compaction() -> AutoCompactionConfig {
        AutoCompactionConfig {
            log_size_budget: 8 << 30,
            check_interval: Duration::from_millis(250),
            trigger_fraction: 0.9,
            compact_fraction: 0.1,
            max_compacted_bytes: 1 << 30,
            threads: 4,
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
            hot_compaction: Some(Self::default_hot_compaction()),
            cold_compaction: Some(Self::default_cold_compaction()),
            ..Self::new(root)
        }
    }

    pub(crate) fn layer_device_options(&self, pre_allocate: bool) -> DeviceOptions {
        DeviceOptions {
            pre_allocate,
            ..self.device
        }
    }

    pub(crate) fn validate(&self) -> io::Result<()> {
        validate_device_params(self.device.segment_bits, self.device.io_threads)?;
        if !self.hot_index_buckets.is_power_of_two() || self.hot_index_buckets > i32::MAX as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "hot_index_buckets must be a power of two in 1..=i32::MAX",
            ));
        }
        if !self.cold_index_buckets.is_power_of_two() || self.cold_index_buckets > i32::MAX as u64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cold_index_buckets must be a power of two below 2^31",
            ));
        }
        if self.max_sessions > MAX_CONFIGURABLE_SLOTS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_sessions exceeds MAX_CONFIGURABLE_SLOTS",
            ));
        }
        if self.max_completed_sessions > MAX_CONFIGURABLE_SLOTS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "max_completed_sessions exceeds MAX_CONFIGURABLE_SLOTS",
            ));
        }
        self.hot_log.validate()?;
        self.cold_log.validate()?;
        self.cold_index_log.validate()?;
        if self.hot_log.page_bits > self.cold_log.page_bits {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "hot_log.page_bits ({}) must not exceed cold_log.page_bits ({})",
                    self.hot_log.page_bits, self.cold_log.page_bits
                ),
            ));
        }
        if let Some(rc) = self.hot_read_cache {
            rc.log.validate()?;
        }
        if let Some(compaction) = self.hot_compaction {
            compaction.validate()?;
        }
        if let Some(compaction) = self.cold_compaction {
            compaction.validate()?;
        }
        Ok(())
    }

    /// Parses the FASTER `[f2.hot]` and `[f2.cold]` tables. When `f2.filepath`
    /// is provided, layer paths are relative to `f2.filepath` (an explicit
    /// empty `f2.filepath = ""` is rejected); when `f2.filepath` is omitted
    /// (matching upstream C++ `F2Kv::FromConfigString`), `f2.hot.filepath` and
    /// `f2.cold.filepath` are used directly as standalone layer directories.
    /// An empty `f2.hot.filepath = ""` configures a memory-only (`NullDevice`) hot tier.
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
        let root = match filepath {
            Some(fp) if fp.as_os_str().is_empty() => {
                return Err(invalid("f2.filepath must identify the storage root"));
            }
            Some(fp) => fp,
            None => PathBuf::new(),
        };
        validate_device(segment_bits, io_threads)?;
        if max_sessions > MAX_CONFIGURABLE_SLOTS {
            return Err(invalid("max_sessions exceeds MAX_CONFIGURABLE_SLOTS"));
        }
        if max_completed_sessions > MAX_CONFIGURABLE_SLOTS {
            return Err(invalid(
                "max_completed_sessions exceeds MAX_CONFIGURABLE_SLOTS",
            ));
        }
        if hot.checkpoint_dir.is_some() {
            return Err(invalid(
                "F2 places hot checkpoints beneath the hot directory",
            ));
        }
        if cold.checkpoint_dir.is_some() {
            return Err(invalid(
                "F2 places cold checkpoints beneath the cold directory",
            ));
        }
        if cold.read_cache.as_ref().is_some_and(|rc| rc.enabled) {
            return Err(invalid("F2 cold store does not support read_cache"));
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
            root,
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
            device: DeviceOptions {
                pre_allocate: false,
                direct,
                segment_bits,
                io_threads,
                io_backend: io_backend.into(),
                max_pending_ios,
                max_open_segments,
            },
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

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct F2File {
    f2: F2Tables,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct F2Tables {
    filepath: Option<PathBuf>,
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
    checkpoint_dir: Option<PathBuf>,
    hlog: HlogTable,
    index: ColdIndexTable,
    read_cache: Option<CacheTable>,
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::guid::Guid;

    const F2_BASE: &str = r#"
[f2]
filepath = "f2-root"

[f2.hot]
filepath = "hot"
[f2.hot.hlog]
in_mem_size_mb = 128
mutable_fraction = 0.5
[f2.hot.index]
table_size = 1024
[f2.hot.read_cache]
enabled = true
in_mem_size_mb = 128
mutable_fraction = 0.5
pre_allocate = true

[f2.cold]
filepath = "cold"
[f2.cold.hlog]
in_mem_size_mb = 128
mutable_fraction = 0.0
[f2.cold.index]
table_size = 1024
in_mem_size_mb = 128
"#;

    #[test]
    fn toml_accepts_the_completed_session_limit_and_rejects_larger_values() {
        let parse = |limit: usize| {
            let text = F2_BASE.replace("[f2]", &format!("[f2]\nmax_completed_sessions = {limit}"));
            F2Config::from_toml_str(&text)
        };
        assert_eq!(
            parse(MAX_CONFIGURABLE_SLOTS)
                .unwrap()
                .max_completed_sessions,
            MAX_CONFIGURABLE_SLOTS
        );
        assert!(matches!(
            parse(MAX_CONFIGURABLE_SLOTS + 1),
            Err(ConfigError::Invalid(message)) if message.contains("max_completed_sessions")
        ));
    }

    #[test]
    fn from_toml_file_and_hot_read_cache_and_validation_errors() {
        let path = std::env::temp_dir().join(format!("raster-f2-cfg-{}.toml", Guid::new()));
        std::fs::write(&path, F2_BASE).unwrap();
        let cfg = F2Config::from_toml_file(&path).unwrap();
        std::fs::remove_file(&path).unwrap();

        let rc = cfg.hot_read_cache.expect("hot read cache parsed");
        assert!(rc.pre_allocate);
        assert_eq!(rc.log.memory_pages, 4);

        // Missing file returns ConfigError::Io.
        assert!(matches!(
            F2Config::from_toml_file(&path),
            Err(ConfigError::Io(_))
        ));

        // Unknown top-level table rejected by deny_unknown_fields.
        let extra = format!("{F2_BASE}\n[sibling]\nx = 1\n");
        assert!(matches!(
            F2Config::from_toml_str(&extra),
            Err(ConfigError::Toml(_))
        ));

        // Hot checkpoint_dir override rejected.
        let bad_ckpt = F2_BASE.replace(
            "[f2.hot]\nfilepath = \"hot\"",
            "[f2.hot]\nfilepath = \"hot\"\ncheckpoint_dir = \"custom\"",
        );
        assert!(matches!(
            F2Config::from_toml_str(&bad_ckpt),
            Err(ConfigError::Invalid(_))
        ));

        // Empty f2.filepath rejected.
        let empty_root = F2_BASE.replace("filepath = \"f2-root\"", "filepath = \"\"");
        assert!(matches!(
            F2Config::from_toml_str(&empty_root),
            Err(ConfigError::Invalid(_))
        ));
    }
}
