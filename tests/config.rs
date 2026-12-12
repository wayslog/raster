use rasterkv::{ConfigError, F2Config, Guid, StoreConfig};

const CONFIG: &str = r#"
[faster]
filepath = "store-data"
checkpoint_dir = "checkpoints"
[faster.hlog]
in_mem_size_mb = 1024
mutable_fraction = 0.85
pre_allocate = false
[faster.hlog.compaction]
enabled = true
hlog_size_budget_mb = 2048
trigger_pct = 0.8
compact_pct = 0.2
max_compacted_size_mb = 512
check_interval_ms = 250
num_threads = 4
[faster.index]
table_size = 128
[faster.read_cache]
enabled = true
in_mem_size_mb = 512
mutable_fraction = 0.81
pre_allocate = false
"#;

#[test]
fn faster_from_toml_string() {
    let config = StoreConfig::from_toml_str(CONFIG).unwrap();
    assert_eq!(config.index_buckets, 128);
    assert_eq!(config.log.memory_pages, 32);
    assert_eq!(config.log.mutable_fraction, 0.85);
    assert!(!config.device.pre_allocate);
    assert_eq!(config.filepath.unwrap().to_str(), Some("store-data"));
    assert_eq!(config.log_size_budget, 2048 << 20);
    let cache = config.read_cache.unwrap();
    assert_eq!(cache.log.memory_pages, 16);
    assert_eq!(cache.log.mutable_fraction, 0.81);
    assert!(!cache.pre_allocate);
    let compaction = config.auto_compaction.unwrap();
    assert_eq!(compaction.check_interval.as_millis(), 250);
    assert_eq!(compaction.max_compacted_bytes, 512 << 20);
    assert_eq!(compaction.threads, 4);
}

#[test]
fn faster_from_toml_file() {
    let file = std::env::temp_dir().join(format!("raster-config-{}.toml", std::process::id()));
    std::fs::write(&file, CONFIG).unwrap();
    assert_eq!(
        StoreConfig::from_toml_file(&file).unwrap().index_buckets,
        128
    );
    std::fs::remove_file(file).unwrap();
}

#[test]
fn config_file_errors_preserve_the_cause_for_the_caller() {
    use std::error::Error;

    let path = std::env::temp_dir().join(format!("raster-{}.toml", Guid::new()));
    let error = StoreConfig::from_toml_file(&path).unwrap_err();
    let ConfigError::Io(ref cause) = error else {
        panic!("expected a file error, got {error:?}");
    };
    assert_eq!(cause.kind(), std::io::ErrorKind::NotFound);
    assert!(error.source().unwrap().is::<std::io::Error>());
    assert_eq!(error.to_string(), cause.to_string());

    std::fs::write(&path, "[faster").unwrap();
    let error = StoreConfig::from_toml_file(&path).unwrap_err();
    let ConfigError::Toml(ref cause) = error else {
        panic!("expected a parse error, got {error:?}");
    };
    assert!(error.source().unwrap().is::<toml::de::Error>());
    assert_eq!(error.to_string(), cause.to_string());

    std::fs::write(&path, CONFIG.replace("table_size = 128", "table_size = 3")).unwrap();
    let error = StoreConfig::from_toml_file(&path).unwrap_err();
    std::fs::remove_file(path).unwrap();
    assert!(matches!(error, ConfigError::Invalid(_)));
    assert!(error.to_string().contains("index.table_size"));
    assert!(error.source().is_none());
}

#[test]
fn f2_from_toml_string_is_explicitly_unsupported() {
    let error = StoreConfig::from_toml_str("[f2]\nfilepath = 'f2-store'").unwrap_err();
    assert!(error.to_string().contains("F2"));
}

#[test]
fn f2_from_toml_file_is_explicitly_unsupported() {
    let file = std::env::temp_dir().join(format!("raster-config-f2-{}.toml", std::process::id()));
    std::fs::write(&file, "[f2]\nfilepath = 'f2-store'").unwrap();
    let error = StoreConfig::from_toml_file(&file).unwrap_err();
    std::fs::remove_file(file).unwrap();
    assert!(error.to_string().contains("F2"));
}

#[test]
fn defaults_and_integer_mutable_fraction_are_supported() {
    let config = StoreConfig::from_toml_str(
        "filepath = ''\n[hlog]\nin_mem_size_mb = 128\nmutable_fraction = 1\n[index]\ntable_size = 64",
    )
    .unwrap();
    assert_eq!(config.log.mutable_fraction, 1.0);
    assert!(config.read_cache.is_none());
    assert!(config.auto_compaction.is_none());
    assert_eq!(config.log_size_budget, 0);
    assert!(config.filepath.is_none());
}

#[test]
fn invalid_geometry_and_unknown_fields_are_rejected() {
    for (from, to) in [
        ("table_size = 128", "table_size = 3"),
        ("in_mem_size_mb = 1024", "in_mem_size_mb = 96"),
        ("mutable_fraction = 0.85", "mutable_fraction = nan"),
        ("num_threads = 4", "num_threads = 0"),
        ("hlog_size_budget_mb = 2048", "hlog_size_budget_mb = 0"),
        (
            "hlog_size_budget_mb = 2048",
            "hlog_size_budget_mb = 9223372036854775807",
        ),
        ("table_size = 128", "table_size = 128\nmisspelled = true"),
    ] {
        assert!(
            StoreConfig::from_toml_str(&CONFIG.replace(from, to)).is_err(),
            "accepted {to}"
        );
    }
}

#[test]
fn partial_configuration_requires_filepath_and_compaction_budget() {
    for text in [
        CONFIG.replace("filepath = \"store-data\"\n", ""),
        CONFIG.replace("hlog_size_budget_mb = 2048\n", ""),
        CONFIG
            .replace("hlog_size_budget_mb = 2048\n", "")
            .replace("enabled = true", "enabled = false"),
    ] {
        assert!(
            StoreConfig::from_toml_str(&text).is_err(),
            "required field silently defaulted"
        );
    }
}

#[test]
fn disabled_cache_ignores_unused_geometry() {
    let text = CONFIG
        .replace(
            "[faster.read_cache]\nenabled = true",
            "[faster.read_cache]\nenabled = false",
        )
        .replace("in_mem_size_mb = 512", "in_mem_size_mb = 3")
        .replace("mutable_fraction = 0.81", "mutable_fraction = nan");
    assert!(
        StoreConfig::from_toml_str(&text)
            .unwrap()
            .read_cache
            .is_none()
    );
}

#[test]
fn configuration_rejects_impossible_window_and_compaction_budget() {
    for (from, to) in [
        ("in_mem_size_mb = 1024", "in_mem_size_mb = 268435456"),
        ("hlog_size_budget_mb = 2048", "hlog_size_budget_mb = 512"),
    ] {
        assert!(
            StoreConfig::from_toml_str(&CONFIG.replace(from, to)).is_err(),
            "accepted {to}"
        );
    }
}

#[test]
fn toml_and_direct_configuration_share_preallocation_defaults() {
    let parsed = StoreConfig::from_toml_str("filepath = ''\n[hlog]\nin_mem_size_mb = 256\n[index]\ntable_size = 64\n[read_cache]\nenabled = true").unwrap();
    assert_eq!(
        parsed.device.pre_allocate,
        StoreConfig::default().device.pre_allocate
    );
    assert_eq!(
        parsed.read_cache.unwrap().pre_allocate,
        rasterkv::ReadCacheConfig::default().pre_allocate
    );
}

#[test]
fn parses_f2_log_geometry_and_compaction_budgets() {
    let text = r#"
[f2]
filepath = "f2_store"

[f2.hot]
filepath = "hot"

[f2.hot.hlog]
in_mem_size_mb = 128

[f2.hot.index]
table_size = 256

[f2.cold]
filepath = "cold"

[f2.cold.hlog]
in_mem_size_mb = 256
mutable_fraction = 0

[f2.cold.hlog.compaction]
enabled = true
hlog_size_budget_mb = 512
num_threads = 2

[f2.cold.index]
table_size = 1024
in_mem_size_mb = 128
mutable_fraction = 0.5
"#;
    let config = F2Config::from_toml_str(text).unwrap();
    assert_eq!(config.root, std::path::Path::new("f2_store"));
    assert_eq!(config.hot_dir, std::path::Path::new("hot"));
    assert_eq!(config.cold_dir, std::path::Path::new("cold"));
    assert_eq!(config.hot_index_buckets, 256);
    assert_eq!(config.cold_index_buckets, 1024);
    assert_eq!(config.hot_log.memory_pages, 4);
    assert_eq!(config.cold_log.memory_pages, 8);
    assert_eq!(config.cold_index_log.memory_pages, 4);
    assert_eq!(config.cold_index_log.mutable_fraction, 0.5);
    assert!(!config.hot_pre_allocate);
    assert!(!config.cold_pre_allocate);
    assert!(!config.cold_index_pre_allocate);
    let cold_policy = config.cold_compaction.unwrap();
    assert_eq!(cold_policy.log_size_budget, 512 << 20);
    assert_eq!(cold_policy.threads, 2);
    assert!(config.hot_compaction.is_none());
    for (section, setting, diagnostic) in [
        ("[f2.cold]", "checkpoint_dir = 'other'", "cold checkpoints"),
        ("[f2.cold]", "read_cache.enabled = true", "read_cache"),
    ] {
        let input = text.replace(section, &format!("{section}\n{setting}"));
        assert!(matches!(
            F2Config::from_toml_str(&input),
            Err(ConfigError::Invalid(message)) if message.contains(diagnostic)
        ));
    }
    assert!(
        F2Config::from_toml_str(&text.replace("table_size = 1024", "table_size = 17")).is_err()
    );

    let eager_text = format!("{text}\n")
        .replace(
            "[f2.hot.hlog]\nin_mem_size_mb = 128",
            "[f2.hot.hlog]\nin_mem_size_mb = 128\npre_allocate = true",
        )
        .replace(
            "[f2.cold.hlog]\nin_mem_size_mb = 256",
            "[f2.cold.hlog]\nin_mem_size_mb = 256\npre_allocate = true",
        )
        .replace(
            "mutable_fraction = 0.5",
            "mutable_fraction = 0.5\npre_allocate = true",
        );
    let eager = F2Config::from_toml_str(&eager_text).unwrap();
    assert!(eager.hot_pre_allocate);
    assert!(eager.cold_pre_allocate);
    assert!(eager.cold_index_pre_allocate);
}

#[test]
fn parses_device_options_and_validates_bounds() {
    let default_store = StoreConfig::from_toml_str(CONFIG).unwrap();
    assert!(!default_store.device.direct);
    assert_eq!(default_store.device.segment_bits, 30);
    assert_eq!(default_store.device.io_threads, 8);

    let custom_store = StoreConfig::from_toml_str(&CONFIG.replace(
        "filepath = \"store-data\"\n",
        "filepath = \"store-data\"\ndirect = true\nsegment_bits = 20\nio_threads = 4\n",
    ))
    .unwrap();
    assert!(custom_store.device.direct);
    assert_eq!(custom_store.device.segment_bits, 20);
    assert_eq!(custom_store.device.io_threads, 4);

    for bad in [
        "segment_bits = 8",
        "segment_bits = 63",
        "io_threads = 0",
        "io_threads = 257",
    ] {
        assert!(
            StoreConfig::from_toml_str(&CONFIG.replace(
                "filepath = \"store-data\"\n",
                &format!("filepath = \"store-data\"\n{bad}\n"),
            ))
            .is_err(),
            "accepted invalid {bad}"
        );
    }

    let f2_toml = r#"
[f2]
filepath = "f2_store"
direct = true
segment_bits = 18
io_threads = 3

[f2.hot]
filepath = ""
[f2.hot.hlog]
in_mem_size_mb = 128
[f2.hot.index]
table_size = 256

[f2.cold]
filepath = "cold"
[f2.cold.hlog]
in_mem_size_mb = 256
mutable_fraction = 0
[f2.cold.index]
table_size = 1024
in_mem_size_mb = 128
"#;
    let f2 = F2Config::from_toml_str(f2_toml).unwrap();
    assert!(f2.device.direct);
    assert_eq!(f2.device.segment_bits, 18);
    assert_eq!(f2.device.io_threads, 3);
    assert!(f2.hot_dir.as_os_str().is_empty());
    assert_eq!(f2.cold_dir, std::path::Path::new("cold"));

    // Cold filepath must still be non-empty, hot.filepath key must exist,
    // and device bounds / unknown fields must be rejected.
    assert!(
        F2Config::from_toml_str(&f2_toml.replace("filepath = \"cold\"", "filepath = \"\""))
            .is_err()
    );
    assert!(F2Config::from_toml_str(&f2_toml.replace("filepath = \"\"\n", "")).is_err());
    assert!(
        F2Config::from_toml_str(&f2_toml.replace("segment_bits = 18", "segment_bits = 8")).is_err()
    );
    assert!(F2Config::from_toml_str(&f2_toml.replace("io_threads = 3", "io_threads = 0")).is_err());
    assert!(
        F2Config::from_toml_str(&f2_toml.replace("io_threads = 3", "io_threads = 3\nbogus = 1"))
            .is_err()
    );
}
