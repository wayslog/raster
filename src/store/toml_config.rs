//! TOML configuration parsing for [`StoreConfig`] and shared schema helpers.
use super::auto_compact::AutoCompactionConfig;
use super::config::StoreConfig;
use crate::common::epoch::{MAX_CONFIGURABLE_SLOTS, MAX_SLOTS};
use crate::device::{
    DEFAULT_MAX_OPEN_SEGMENTS, DEFAULT_MAX_PENDING_IOS, DeviceOptions, IoBackend, MAX_IO_THREADS,
    MAX_SEGMENT_BITS, MIN_SEGMENT_BITS,
};
use crate::log::LogConfig;
use crate::log::read_cache::ReadCacheConfig;
use crate::types::address::Address;
use serde::Deserialize;
use std::path::{Path, PathBuf};
use std::time::Duration;

#[derive(Debug)]
pub enum ConfigError {
    Io(std::io::Error),
    Toml(toml::de::Error),
    Invalid(String),
}

impl std::fmt::Display for ConfigError {
    fn fmt(&self, out: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(error) => error.fmt(out),
            Self::Toml(error) => error.fmt(out),
            Self::Invalid(error) => error.fmt(out),
        }
    }
}

impl std::error::Error for ConfigError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(error) => Some(error),
            Self::Toml(error) => Some(error),
            Self::Invalid(_) => None,
        }
    }
}

pub(crate) fn invalid(message: &str) -> ConfigError {
    ConfigError::Invalid(message.into())
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum TomlIoBackend {
    ThreadPool,
    IoUring,
}

impl From<TomlIoBackend> for IoBackend {
    fn from(value: TomlIoBackend) -> Self {
        match value {
            TomlIoBackend::ThreadPool => IoBackend::ThreadPool,
            TomlIoBackend::IoUring => IoBackend::IoUring,
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct StoreTomlFile {
    pub filepath: String,
    pub checkpoint_dir: Option<PathBuf>,
    #[serde(default)]
    pub direct: bool,
    #[serde(default = "default_segment_bits")]
    pub segment_bits: u32,
    #[serde(default = "default_io_threads")]
    pub io_threads: usize,
    #[serde(default = "default_io_backend")]
    pub io_backend: TomlIoBackend,
    #[serde(default = "default_max_pending_ios")]
    pub max_pending_ios: usize,
    #[serde(default = "default_max_open_segments")]
    pub max_open_segments: usize,
    #[serde(default = "default_max_sessions")]
    pub max_sessions: usize,
    pub hlog: HlogTable,
    pub index: IndexTable,
    pub read_cache: Option<CacheTable>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct HlogTable {
    pub in_mem_size_mb: u64,
    #[serde(default = "mutable_fraction")]
    pub mutable_fraction: f64,
    #[serde(default)]
    pub pre_allocate: bool,
    pub compaction: Option<CompactionTable>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct IndexTable {
    pub table_size: u64,
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct CacheTable {
    pub enabled: bool,
    pub in_mem_size_mb: u64,
    pub mutable_fraction: f64,
    pub pre_allocate: bool,
}

impl Default for CacheTable {
    fn default() -> Self {
        Self {
            enabled: false,
            in_mem_size_mb: 256,
            mutable_fraction: 0.9,
            pre_allocate: false,
        }
    }
}

#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
pub(crate) struct CompactionTable {
    pub enabled: bool,
    pub hlog_size_budget_mb: Option<u64>,
    pub trigger_pct: f64,
    pub compact_pct: f64,
    pub max_compacted_size_mb: u64,
    pub check_interval_ms: u64,
    pub num_threads: usize,
}

impl Default for CompactionTable {
    fn default() -> Self {
        Self {
            enabled: false,
            hlog_size_budget_mb: None,
            trigger_pct: 0.8,
            compact_pct: 0.2,
            max_compacted_size_mb: 512,
            check_interval_ms: 250,
            num_threads: 4,
        }
    }
}

pub(crate) fn mutable_fraction() -> f64 {
    0.9
}
pub(crate) fn default_segment_bits() -> u32 {
    30
}
pub(crate) fn default_io_threads() -> usize {
    8
}
pub(crate) fn default_io_backend() -> TomlIoBackend {
    TomlIoBackend::ThreadPool
}
pub(crate) fn default_max_pending_ios() -> usize {
    DEFAULT_MAX_PENDING_IOS
}
pub(crate) fn default_max_open_segments() -> usize {
    DEFAULT_MAX_OPEN_SEGMENTS
}
pub(crate) fn default_max_sessions() -> usize {
    MAX_SLOTS
}

pub(crate) fn validate_device(segment_bits: u32, io_threads: usize) -> Result<(), ConfigError> {
    if !(MIN_SEGMENT_BITS..=MAX_SEGMENT_BITS).contains(&segment_bits) {
        return Err(invalid("segment_bits must be between 9 and 62"));
    }
    if !(1..=MAX_IO_THREADS).contains(&io_threads) {
        return Err(invalid("io_threads must be between 1 and 256"));
    }
    Ok(())
}

fn megabytes(value: u64) -> Result<u64, ConfigError> {
    value
        .checked_mul(1 << 20)
        .ok_or_else(|| invalid("size in MiB overflows u64"))
}

pub(crate) fn log_config(memory_mb: u64, fraction: f64) -> Result<LogConfig, ConfigError> {
    if !fraction.is_finite() || !(0.0..=1.0).contains(&fraction) {
        return Err(invalid(
            "mutable_fraction must be finite and between zero and one",
        ));
    }
    let bytes = megabytes(memory_mb)?;
    if bytes < 128 << 20 || !bytes.is_power_of_two() {
        return Err(invalid(
            "in_mem_size_mb must be a power of two and at least 128",
        ));
    }
    if bytes >> 25 > Address::MAX_PAGE + 1 {
        return Err(invalid(
            "in_mem_size_mb exceeds the hybrid log address space",
        ));
    }
    Ok(LogConfig {
        page_bits: 25,
        memory_pages: bytes >> 25,
        mutable_fraction: fraction,
    })
}

pub(crate) fn index_buckets(buckets: u64) -> Result<u64, ConfigError> {
    if !buckets.is_power_of_two() || buckets > i32::MAX as u64 {
        return Err(invalid(
            "index.table_size must be a power of two no greater than i32::MAX",
        ));
    }
    Ok(buckets)
}

pub(crate) fn compaction_config(
    log: LogConfig,
    policy: Option<CompactionTable>,
) -> Result<Option<AutoCompactionConfig>, ConfigError> {
    if policy
        .as_ref()
        .is_some_and(|config| config.hlog_size_budget_mb.is_none())
    {
        return Err(invalid("hlog.compaction requires hlog_size_budget_mb"));
    }
    match policy {
        Some(compaction) if compaction.enabled => {
            let budget = megabytes(
                compaction
                    .hlog_size_budget_mb
                    .expect("required budget checked"),
            )?;
            let max_bytes = megabytes(compaction.max_compacted_size_mb)?;
            if budget < log.memory_pages * (1 << log.page_bits)
                || max_bytes == 0
                || compaction.check_interval_ms == 0
                || compaction.num_threads == 0
                || compaction.num_threads > 64
                || !compaction.trigger_pct.is_finite()
                || !(0.0..=1.0).contains(&compaction.trigger_pct)
                || compaction.trigger_pct == 0.0
                || !compaction.compact_pct.is_finite()
                || !(0.0..=1.0).contains(&compaction.compact_pct)
                || compaction.compact_pct == 0.0
            {
                return Err(invalid(
                    "enabled compaction requires a budget at least as large as the memory window, positive max size and interval, 1..64 threads and fractions in (0, 1]",
                ));
            }
            Ok(Some(AutoCompactionConfig {
                log_size_budget: budget,
                check_interval: Duration::from_millis(compaction.check_interval_ms),
                trigger_fraction: compaction.trigger_pct,
                compact_fraction: compaction.compact_pct,
                max_compacted_bytes: max_bytes,
                threads: compaction.num_threads,
            }))
        }
        _ => Ok(None),
    }
}

impl StoreConfig {
    /// Parses either `[faster.hlog]`/`[faster.index]` or top-level `[hlog]`/`[index]`.
    /// F2 and unknown fields are rejected. Memory sizes use MiB and 32 MiB pages.
    /// When `pre_allocate` is false (the default), frames beyond pages 0 and 1
    /// are allocated lazily on demand.
    pub fn from_toml_str(text: &str) -> Result<Self, ConfigError> {
        let mut value: toml::Value = toml::from_str(text).map_err(ConfigError::Toml)?;
        if value.get("f2").is_some() {
            return Err(invalid("F2 configuration is not supported"));
        }
        if value.get("faster").is_some() {
            let table = value
                .as_table_mut()
                .ok_or_else(|| invalid("configuration must be a table"))?;
            if table.len() != 1 {
                return Err(invalid("only the faster table is supported at the root"));
            }
            value = table.remove("faster").expect("checked faster table");
        }
        let parsed: StoreTomlFile = value.try_into().map_err(ConfigError::Toml)?;
        Self::from_parsed(parsed)
    }

    pub(crate) fn from_parsed(parsed: StoreTomlFile) -> Result<Self, ConfigError> {
        validate_device(parsed.segment_bits, parsed.io_threads)?;
        if parsed.max_sessions > MAX_CONFIGURABLE_SLOTS {
            return Err(invalid("max_sessions exceeds MAX_CONFIGURABLE_SLOTS"));
        }
        let buckets = index_buckets(parsed.index.table_size)?;
        let log = log_config(parsed.hlog.in_mem_size_mb, parsed.hlog.mutable_fraction)?;
        let read_cache = match parsed.read_cache {
            Some(cache) if cache.enabled => {
                let log = log_config(cache.in_mem_size_mb, cache.mutable_fraction)?;
                Some(ReadCacheConfig {
                    log,
                    pre_allocate: cache.pre_allocate,
                })
            }
            _ => None,
        };
        let auto_compaction = compaction_config(log, parsed.hlog.compaction)?;
        Ok(Self {
            index_buckets: buckets,
            filepath: (!parsed.filepath.is_empty()).then(|| PathBuf::from(parsed.filepath)),
            checkpoint_dir: parsed.checkpoint_dir,
            device: DeviceOptions {
                pre_allocate: parsed.hlog.pre_allocate,
                direct: parsed.direct,
                segment_bits: parsed.segment_bits,
                io_threads: parsed.io_threads,
                io_backend: parsed.io_backend.into(),
                max_pending_ios: parsed.max_pending_ios,
                max_open_segments: parsed.max_open_segments,
            },
            max_sessions: parsed.max_sessions,
            log,
            read_cache,
            auto_compaction,
            log_size_budget: auto_compaction.map_or(0, |config| config.log_size_budget),
        })
    }

    pub fn from_toml_file(path: impl AsRef<Path>) -> Result<Self, ConfigError> {
        Self::from_toml_str(&std::fs::read_to_string(path).map_err(ConfigError::Io)?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = r#"
[faster]
filepath = "data"
[faster.hlog]
in_mem_size_mb = 128
mutable_fraction = 0.5
[faster.index]
table_size = 1024
"#;

    #[test]
    fn rejects_sibling_table_and_all_invalid_compaction_thresholds() {
        // Baseline without and with valid compaction must parse cleanly first.
        assert!(StoreConfig::from_toml_str(BASE).is_ok());

        // Sibling root table alongside `[faster]` must fail with the root-table message.
        let sibling = format!("{BASE}\n[extra]\nfoo = 1\n");
        match StoreConfig::from_toml_str(&sibling) {
            Err(ConfigError::Invalid(msg)) => assert!(
                msg.contains("only the faster table"),
                "unexpected sibling error: {msg}"
            ),
            other => panic!("expected Invalid for sibling table, got {other:?}"),
        }

        let with_comp = |extra: &str| {
            format!(
                "{BASE}\n[faster.hlog.compaction]\nenabled = true\nhlog_size_budget_mb = 256\n{extra}\n"
            )
        };
        assert!(StoreConfig::from_toml_str(&with_comp("")).is_ok());

        for bad in [
            "trigger_pct = 0.0",
            "trigger_pct = 1.5",
            "compact_pct = 0.0",
            "compact_pct = 1.2",
            "num_threads = 0",
            "check_interval_ms = 0",
            "max_compacted_size_mb = 0",
        ] {
            match StoreConfig::from_toml_str(&with_comp(bad)) {
                Err(ConfigError::Invalid(msg)) => assert!(
                    msg.contains("enabled compaction"),
                    "expected compaction validation error for `{bad}`, got: {msg}"
                ),
                other => panic!("expected Invalid for `{bad}`, got {other:?}"),
            }
        }
        // Budget below the 128 MiB memory window is rejected by compaction validation.
        let tiny_budget =
            format!("{BASE}\n[faster.hlog.compaction]\nenabled = true\nhlog_size_budget_mb = 64\n");
        match StoreConfig::from_toml_str(&tiny_budget) {
            Err(ConfigError::Invalid(msg)) => assert!(
                msg.contains("enabled compaction"),
                "expected compaction budget error, got: {msg}"
            ),
            other => panic!("expected Invalid for tiny budget, got {other:?}"),
        }

        // Non-existent file returns ConfigError::Io.
        assert!(matches!(
            StoreConfig::from_toml_file("/nonexistent/raster-store-config.toml"),
            Err(ConfigError::Io(_))
        ));
    }
}
