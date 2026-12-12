//! Integration tests for I/O error resilience, bounded segment FDs,
//! O(delta) truncation, buffer-pool memory caps, and config validation (#41).

use rasterkv::device::{
    DEFAULT_MAX_OPEN_SEGMENTS, Device, DeviceOptions, FileDevice, ReadCallback, WriteCallback,
};
use rasterkv::{
    Address, ColdIndex, ColdIndexConfig, ColdStore, ColdStoreConfig, DeleteContext, F2Config, F2Kv,
    FasterKv, KeyContext, LogConfig, MAX_CONFIGURABLE_SLOTS, ReadCacheConfig, ReadContext,
    RmwContext, Status, StoreConfig, UpsertContext, ValueSlot,
};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

fn temp_dir(name: &str) -> PathBuf {
    let id = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
    let dir = std::env::temp_dir().join(format!(
        "raster_io_resilience_{name}_{}_{id}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    dir
}

#[derive(Clone)]
struct KvOp {
    key: u64,
    value: u64,
    out: Option<u64>,
}

impl KvOp {
    fn new(key: u64, value: u64) -> Self {
        Self {
            key,
            value,
            out: None,
        }
    }
}

// SAFETY: `u64` is a fixed-size key with stable bytes.
unsafe impl KeyContext<u64> for KvOp {
    fn key(&self) -> &u64 {
        &self.key
    }
}

impl ReadContext<u64, AtomicU64> for KvOp {
    fn get(&mut self, value: &AtomicU64) {
        self.out = Some(value.load(Ordering::Relaxed));
    }
}

// SAFETY: writes a complete `AtomicU64`.
unsafe impl UpsertContext<u64, AtomicU64> for KvOp {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }

    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.value, Ordering::Relaxed);
        true
    }
}

// SAFETY: writes a complete `AtomicU64`.
unsafe impl RmwContext<u64, AtomicU64> for KvOp {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }

    fn rmw_copy(&mut self, old: &AtomicU64, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(old.load(Ordering::Relaxed) + self.value));
    }

    fn rmw_atomic(&mut self, value: &AtomicU64) -> bool {
        value.fetch_add(self.value, Ordering::Relaxed);
        true
    }
}

// SAFETY: `KvOp` owns a complete `u64` key.
unsafe impl DeleteContext<u64> for KvOp {}

/// Custom device that fails every `write_async` once `fail_writes` is enabled,
/// simulating ENOSPC / EIO during background page flushes.
struct FailingWriteDevice {
    fail_writes: Arc<AtomicBool>,
    writes_attempted: Arc<AtomicU64>,
}

impl Device for FailingWriteDevice {
    unsafe fn write_async(&self, _offset: u64, _data: *const u8, _len: usize, done: WriteCallback) {
        self.writes_attempted.fetch_add(1, Ordering::Relaxed);
        if self.fail_writes.load(Ordering::Acquire) {
            done(Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "injected ENOSPC",
            )));
        } else {
            done(Ok(()));
        }
    }

    fn read_async(&self, _offset: u64, len: usize, done: ReadCallback) {
        done(Ok(vec![0u8; len]));
    }

    fn sync(&self) -> io::Result<()> {
        if self.fail_writes.load(Ordering::Acquire) {
            Err(io::Error::new(
                io::ErrorKind::StorageFull,
                "injected ENOSPC",
            ))
        } else {
            Ok(())
        }
    }

    fn truncate(&self, offset: u64, done: Box<dyn FnOnce(u64) + Send>) {
        done(offset);
    }
}

#[test]
fn flush_failure_propagates_io_error_without_panicking() {
    let fail_writes = Arc::new(AtomicBool::new(true));
    let writes_attempted = Arc::new(AtomicU64::new(0));
    let device = Arc::new(FailingWriteDevice {
        fail_writes: Arc::clone(&fail_writes),
        writes_attempted: Arc::clone(&writes_attempted),
    });

    // Small 4-page ring (4 KiB pages) so writing ~300 keys forces a page flush.
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 1024,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        },
        device,
    );

    let mut session = store.start_session();
    let mut saw_io_error = false;
    let mut last_ok_key = 0u64;
    for k in 1..=2000u64 {
        let mut op = KvOp::new(k, k * 10);
        let status = session.upsert(&mut op, k);
        if status == Status::IoError {
            saw_io_error = true;
            break;
        }
        assert_eq!(
            status,
            Status::Ok,
            "unexpected status at key {k}: {status:?}"
        );
        last_ok_key = k;
    }

    assert!(
        saw_io_error,
        "expected Status::IoError once page flush fails"
    );
    assert!(writes_attempted.load(Ordering::Relaxed) > 0);
    assert!(last_ok_key > 0);

    // Existing resident key written just before the flush failure remains readable.
    let mut read = KvOp::new(last_ok_key, 0);
    let rstatus = session.read(&mut read, 30_000);
    assert_eq!(rstatus, Status::Ok);
    assert_eq!(read.out, Some(last_ok_key * 10));

    // Subsequent foreground writes (rmw on missing keys, delete on existing keys
    // in the read-only region) that allocate must return Status::IoError rather
    // than panicking.
    let mut rmw_err = false;
    let mut del_err = false;
    for k in 10_000..10_500u64 {
        let mut op = KvOp::new(k, 1);
        if session.rmw(&mut op, k) == Status::IoError {
            rmw_err = true;
            break;
        }
    }
    for k in 1..=last_ok_key {
        let op = KvOp::new(k, 0);
        if session.delete(&op, 20_000 + k) == Status::IoError {
            del_err = true;
            break;
        }
    }
    assert!(
        rmw_err,
        "RMW allocation must return Status::IoError after flush failure"
    );
    assert!(
        del_err,
        "Delete tombstone allocation must return Status::IoError after flush failure"
    );

    // Compaction must fail with Status::IoError rather than panicking or
    // silently succeeding when the read-only range is non-empty.
    assert!(
        store.safe_read_only_address() > store.begin_address(),
        "expected non-empty read-only region before compaction"
    );
    let compact_until = store.tail_address();
    let compact_res = session.compact(compact_until, false, 1, false);
    assert_eq!(
        compact_res,
        Err(Status::IoError),
        "compact must propagate Status::IoError on flush failure"
    );

    drop(session);
    drop(store);
}

#[test]
fn file_device_caps_open_segments_and_preserves_data_across_reopen() {
    let dir = temp_dir("fd_cap");
    let segment_bits = 12; // 4 KiB per segment
    let seg_size = 1u64 << segment_bits;
    let max_open = 4usize;
    let total_segments = 32u64;

    {
        let dev = FileDevice::open_with_options(&dir, segment_bits, 2, false, max_open).unwrap();
        let mut buf = vec![0u8; 512];
        for seg in 0..total_segments {
            buf[..8].copy_from_slice(&seg.to_le_bytes());
            buf[8..16].copy_from_slice(&(seg ^ 0xA5A5_5A5A_1234_5678).to_le_bytes());
            let (tx, rx) = std::sync::mpsc::channel();
            // SAFETY: `buf` stays alive and unmodified until `rx.recv()` completes.
            unsafe {
                dev.write_async(
                    seg * seg_size,
                    buf.as_ptr(),
                    buf.len(),
                    Box::new(move |res| {
                        let _ = tx.send(res);
                    }),
                );
            }
            rx.recv().unwrap().unwrap();
            assert!(
                dev.cached_segments() <= max_open,
                "open segments {} exceeded cap {}",
                dev.cached_segments(),
                max_open
            );
        }
        dev.sync().unwrap();
        assert!(dev.cached_segments() <= max_open);
    }

    // Reopen fresh device with the same small cap and verify all 32 segments.
    {
        let dev = FileDevice::open_with_options(&dir, segment_bits, 2, false, max_open).unwrap();
        for seg in 0..total_segments {
            let (tx, rx) = std::sync::mpsc::channel();
            dev.read_async(
                seg * seg_size,
                512,
                Box::new(move |res| {
                    let _ = tx.send(res);
                }),
            );
            let buf = rx.recv().unwrap().unwrap();
            assert_eq!(buf.len(), 512);
            assert_eq!(u64::from_le_bytes(buf[..8].try_into().unwrap()), seg);
            assert_eq!(
                u64::from_le_bytes(buf[8..16].try_into().unwrap()),
                seg ^ 0xA5A5_5A5A_1234_5678
            );
            assert!(dev.cached_segments() <= max_open);
        }
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn file_device_high_segment_truncate_is_incremental() {
    let dir = temp_dir("high_truncate");
    let segment_bits = 12; // 4 KiB segments
    let seg_size = 1u64 << segment_bits;

    let dev = FileDevice::open_with_options(&dir, segment_bits, 2, false, 8).unwrap();
    let start = Instant::now();
    let (tx, rx) = std::sync::mpsc::channel();
    dev.truncate(
        1_000_000 * seg_size,
        Box::new(move |off| {
            let _ = tx.send(off);
        }),
    );
    assert_eq!(rx.recv().unwrap(), 1_000_000 * seg_size);
    assert!(
        start.elapsed() < Duration::from_secs(2),
        "truncating at segment 1_000_000 took {:?}",
        start.elapsed()
    );
    drop(dev);

    // Seed high-index segments on disk and verify reopening removes them cleanly.
    std::fs::write(dir.join("log.log1000000"), vec![0u8; 512]).unwrap();
    std::fs::write(dir.join("log.log1000001"), vec![0u8; 512]).unwrap();
    std::fs::write(dir.join("log.log1000002"), vec![0u8; 512]).unwrap();

    let dev = FileDevice::open_with_options(&dir, segment_bits, 2, false, 8).unwrap();
    let start = Instant::now();
    let (tx, rx) = std::sync::mpsc::channel();
    dev.truncate(
        1_000_002 * seg_size,
        Box::new(move |off| {
            let _ = tx.send(off);
        }),
    );
    assert_eq!(rx.recv().unwrap(), 1_000_002 * seg_size);
    assert!(start.elapsed() < Duration::from_secs(2));
    assert!(!dir.join("log.log1000000").exists());
    assert!(!dir.join("log.log1000001").exists());
    assert!(dir.join("log.log1000002").exists());

    drop(dev);
    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn file_device_direct_caps_open_segments_and_truncates() {
    #[repr(align(4096))]
    struct AlignedPage([u8; 4096]);

    let dir = temp_dir("direct_fd_cap");
    let segment_bits = 12; // 4 KiB segments
    let seg_size = 1u64 << segment_bits;
    let max_open = 4usize;
    let total_segments = 16u64;

    {
        let mut page = AlignedPage([0u8; 4096]);
        let dev = FileDevice::open_with_options(&dir, segment_bits, 2, true, max_open).unwrap();
        for seg in 0..total_segments {
            page.0[..8].copy_from_slice(&seg.to_le_bytes());
            page.0[8..16].copy_from_slice(&(seg ^ 0x55AA_AA55_F00D_CAFE).to_le_bytes());
            let (tx, rx) = std::sync::mpsc::channel();
            // SAFETY: `page` stays alive and unmodified until `rx.recv()` completes.
            unsafe {
                dev.write_async(
                    seg * seg_size,
                    page.0.as_ptr(),
                    page.0.len(),
                    Box::new(move |res| {
                        let _ = tx.send(res);
                    }),
                );
            }
            rx.recv().unwrap().unwrap();
            assert!(dev.cached_segments() <= max_open);
        }
        dev.sync().unwrap();
        assert!(dev.cached_segments() <= max_open);

        // Verify all 16 segments survived LRU eviction + sync.
        for seg in 0..total_segments {
            assert!(dir.join(format!("log.log{seg}")).is_file());
            let (tx, rx) = std::sync::mpsc::channel();
            dev.read_async(
                seg * seg_size,
                512,
                Box::new(move |res| {
                    let _ = tx.send(res);
                }),
            );
            let buf = rx.recv().unwrap().unwrap();
            assert_eq!(u64::from_le_bytes(buf[..8].try_into().unwrap()), seg);
            assert_eq!(
                u64::from_le_bytes(buf[8..16].try_into().unwrap()),
                seg ^ 0x55AA_AA55_F00D_CAFE
            );
            assert!(dev.cached_segments() <= max_open);
        }

        // Incremental high-segment truncate on direct device (Windows IOCP / Linux O_DIRECT).
        let start = Instant::now();
        let (tx, rx) = std::sync::mpsc::channel();
        dev.truncate(
            1_000_000 * seg_size,
            Box::new(move |off| {
                let _ = tx.send(off);
            }),
        );
        assert_eq!(rx.recv().unwrap(), 1_000_000 * seg_size);
        assert!(start.elapsed() < Duration::from_secs(2));
        for seg in 0..total_segments {
            assert!(!dir.join(format!("log.log{seg}")).exists());
        }
    }

    let _ = std::fs::remove_dir_all(&dir);
}

#[test]
fn toml_and_stores_propagate_max_open_segments() {
    let base_store_toml = r#"
filepath = ""
[hlog]
in_mem_size_mb = 128
[index]
table_size = 1024
"#;
    let default_store = StoreConfig::from_toml_str(base_store_toml).unwrap();
    assert_eq!(
        default_store.device.max_open_segments,
        DEFAULT_MAX_OPEN_SEGMENTS
    );

    let custom_store =
        StoreConfig::from_toml_str(&format!("max_open_segments = 16\n{base_store_toml}")).unwrap();
    assert_eq!(custom_store.device.max_open_segments, 16);

    let base_f2_toml = r#"
[f2]
filepath = "/tmp/f2_toml_test"
[f2.hot]
filepath = "hot"
[f2.hot.hlog]
in_mem_size_mb = 128
[f2.hot.index]
table_size = 1024
[f2.cold]
filepath = "cold"
[f2.cold.hlog]
in_mem_size_mb = 128
[f2.cold.index]
table_size = 1024
in_mem_size_mb = 128
"#;
    let default_f2 = F2Config::from_toml_str(base_f2_toml).unwrap();
    assert_eq!(
        default_f2.device.max_open_segments,
        DEFAULT_MAX_OPEN_SEGMENTS
    );

    let custom_f2 =
        F2Config::from_toml_str(&base_f2_toml.replace("[f2]\n", "[f2]\nmax_open_segments = 12\n"))
            .unwrap();
    assert_eq!(custom_f2.device.max_open_segments, 12);

    // End-to-end FasterKv and F2Kv open with small segment_bits and max_open_segments.
    let dir = temp_dir("store_fd_cap");
    let store = FasterKv::<u64, AtomicU64>::open(StoreConfig {
        index_buckets: 1024,
        filepath: Some(dir.join("log")),
        device: rasterkv::DeviceOptions {
            segment_bits: 12,
            io_threads: 2,
            max_open_segments: 4,
            ..Default::default()
        },
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    })
    .unwrap();
    let mut session = store.start_session();
    for k in 1..=1000u64 {
        let mut op = KvOp::new(k, k * 3);
        assert_eq!(session.upsert(&mut op, k), Status::Ok);
    }
    drop(session);
    drop(store);
    let _ = std::fs::remove_dir_all(&dir);

    let f2_dir = temp_dir("f2_fd_cap");
    let mut f2_cfg = F2Config::new(&f2_dir);
    f2_cfg.hot_index_buckets = 256;
    f2_cfg.cold_index_buckets = 256;
    f2_cfg.device.segment_bits = 12;
    f2_cfg.device.io_threads = 2;
    f2_cfg.device.max_open_segments = 4;
    f2_cfg.hot_log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    f2_cfg.cold_log = f2_cfg.hot_log;
    f2_cfg.cold_index_log = f2_cfg.hot_log;
    let f2 = F2Kv::<u64, AtomicU64>::open(f2_cfg).unwrap();
    let mut f2_session = f2.try_start_session().unwrap();
    for k in 1..=500u64 {
        let mut op = KvOp::new(k, k * 7);
        assert_eq!(f2_session.upsert(&mut op, k), Status::Ok);
    }
    drop(f2_session);
    drop(f2);
    let _ = std::fs::remove_dir_all(&f2_dir);
}

#[test]
fn invalid_session_limits_and_cold_buckets_leave_no_store_on_disk() {
    let root = temp_dir("invalid_limits");
    let limit = MAX_CONFIGURABLE_SLOTS + 1;
    let store = FasterKv::<u64, AtomicU64>::open(StoreConfig {
        filepath: Some(root.clone()),
        max_sessions: limit,
        ..Default::default()
    });
    assert_eq!(store.err().unwrap().kind(), io::ErrorKind::InvalidInput);

    for (index_buckets, max_sessions) in [(3, 1), (64, limit)] {
        let index = ColdIndex::open(
            &root,
            ColdIndexConfig {
                index_buckets,
                max_sessions,
                ..Default::default()
            },
        );
        let cold = ColdStore::<u64, AtomicU64>::open(
            &root,
            ColdStoreConfig {
                index_buckets,
                max_sessions,
                ..Default::default()
            },
        );
        assert_eq!(index.err().unwrap().kind(), io::ErrorKind::InvalidInput);
        assert_eq!(cold.err().unwrap().kind(), io::ErrorKind::InvalidInput);
    }
    assert!(!root.exists());
}

#[test]
fn invalid_log_and_store_configs_return_invalid_input_without_panicking() {
    let bad_logs = [
        LogConfig {
            page_bits: 11,
            ..LogConfig::default()
        },
        LogConfig {
            page_bits: 26,
            ..LogConfig::default()
        },
        LogConfig {
            memory_pages: 0,
            ..LogConfig::default()
        },
        LogConfig {
            memory_pages: 3,
            ..LogConfig::default()
        },
        LogConfig {
            memory_pages: Address::MAX_PAGE + 2,
            ..LogConfig::default()
        },
        LogConfig {
            mutable_fraction: -0.1,
            ..LogConfig::default()
        },
        LogConfig {
            mutable_fraction: 1.1,
            ..LogConfig::default()
        },
        LogConfig {
            mutable_fraction: f64::NAN,
            ..LogConfig::default()
        },
    ];

    for bad_log in bad_logs {
        let res = FasterKv::<u64, AtomicU64>::open(StoreConfig {
            index_buckets: 1024,
            log: bad_log,
            ..StoreConfig::default()
        });
        assert_eq!(
            res.err().map(|e| e.kind()),
            Some(io::ErrorKind::InvalidInput),
            "expected InvalidInput for {bad_log:?}"
        );
    }

    // Invalid index_buckets.
    for bad_buckets in [0u64, 3, 1000, 1u64 << 31] {
        let res = FasterKv::<u64, AtomicU64>::open(StoreConfig {
            index_buckets: bad_buckets,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                ..LogConfig::default()
            },
            ..StoreConfig::default()
        });
        assert_eq!(
            res.err().map(|e| e.kind()),
            Some(io::ErrorKind::InvalidInput),
            "expected InvalidInput for index_buckets={bad_buckets}"
        );
    }

    // Invalid read cache LogConfig.
    let rc_res = FasterKv::<u64, AtomicU64>::open(StoreConfig {
        index_buckets: 1024,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            ..LogConfig::default()
        },
        read_cache: Some(ReadCacheConfig {
            log: LogConfig {
                page_bits: 10,
                memory_pages: 4,
                ..LogConfig::default()
            },
            pre_allocate: false,
        }),
        ..StoreConfig::default()
    });
    assert_eq!(
        rc_res.err().map(|e| e.kind()),
        Some(io::ErrorKind::InvalidInput)
    );

    // FasterKv::open validates BEFORE creating filepath directory on disk.
    let store_dir = temp_dir("faster_invalid_cfg");
    let bad_store = FasterKv::<u64, AtomicU64>::open(StoreConfig {
        index_buckets: 1024,
        filepath: Some(store_dir.join("log")),
        log: LogConfig {
            page_bits: 10,
            memory_pages: 4,
            ..LogConfig::default()
        },
        ..StoreConfig::default()
    });
    assert_eq!(
        bad_store.err().map(|e| e.kind()),
        Some(io::ErrorKind::InvalidInput)
    );
    assert!(
        !store_dir.exists(),
        "FasterKv::open must validate before creating directories on disk"
    );

    // F2Kv::open validates all configs BEFORE creating directories on disk.
    type F2Case = (&'static str, fn(&mut F2Config));
    let f2_cases: [F2Case; 6] = [
        ("hot_log", |c| c.hot_log.page_bits = 8),
        ("cold_log", |c| c.cold_log.memory_pages = 2),
        ("cold_index_log", |c| {
            c.cold_index_log.mutable_fraction = 1.5;
        }),
        ("hot_read_cache", |c| {
            c.hot_read_cache = Some(ReadCacheConfig {
                log: LogConfig {
                    page_bits: 9,
                    memory_pages: 4,
                    ..LogConfig::default()
                },
                pre_allocate: false,
            });
        }),
        ("hot_index_buckets", |c| c.hot_index_buckets = 3),
        ("cold_index_buckets", |c| c.cold_index_buckets = 0),
    ];
    for (label, mutate) in f2_cases {
        let f2_root = temp_dir(&format!("f2_invalid_{label}"));
        let mut cfg = F2Config::new(&f2_root);
        mutate(&mut cfg);
        let f2_res = F2Kv::<u64, AtomicU64>::open(cfg);
        assert_eq!(
            f2_res.err().map(|e| e.kind()),
            Some(io::ErrorKind::InvalidInput),
            "expected InvalidInput for F2 case {label}"
        );
        assert!(
            !f2_root.exists(),
            "F2Kv::open ({label}) must validate before creating directories on disk"
        );
    }

    // ColdStore::open validates data_log BEFORE creating <root>/index.
    let cold_root = temp_dir("cold_invalid_data_log");
    let cold_res = ColdStore::<u64, AtomicU64>::open(
        &cold_root,
        ColdStoreConfig {
            index_buckets: 256,
            index_log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                ..LogConfig::default()
            },
            index_device: DeviceOptions::default(),
            data_log: LogConfig {
                page_bits: 10,
                memory_pages: 4,
                ..LogConfig::default()
            },
            data_device: DeviceOptions::default(),
            ..ColdStoreConfig::default()
        },
    );
    assert_eq!(
        cold_res.err().map(|e| e.kind()),
        Some(io::ErrorKind::InvalidInput)
    );
    assert!(
        !cold_root.exists(),
        "ColdStore::open must validate data_log before creating directories"
    );
}
