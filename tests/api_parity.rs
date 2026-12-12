mod common;

use common::varlen::{TestDirectory, VarKey, VarRequest, VarValue};
use rasterkv::{
    Action, Address, AutoCompaction, AutoCompactionConfig, ColdIndex, ColdIndexEntry,
    ColdIndexOutcome, ColdIndexResult, ColdIndexSession, ColdIndexUpdate, ColdStore,
    ColdStoreSession, CompactionResult, ConfigError, DeleteContext, DeleteOptions, Device,
    DeviceOptions, F2CompactionOptions, F2Config, F2IndexDistribution, F2Kv, F2Session, FasterKv,
    FileDevice, GcCompleteCallback, GrowCallback, Guid, IndexCallback, IndexStats, KeyContext,
    LogCallback, LogConfig, NullDevice, Phase, ReadCacheConfig, ReadContext, ReadOptions,
    RecoveryInfo, RmwContext, RmwOptions, Session, Status, StoreConfig, SystemState,
    TruncateCallback, UpsertContext, ValueSlot, faster_hash, faster_hash_u64,
};
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

#[derive(Clone)]
struct CounterOp {
    key: u64,
    input: u64,
    out: Rc<Cell<Option<(Status, u64)>>>,
    completions: Rc<Cell<usize>>,
}

impl CounterOp {
    fn new(key: u64, input: u64) -> Self {
        Self {
            key,
            input,
            out: Rc::new(Cell::new(None)),
            completions: Rc::new(Cell::new(0)),
        }
    }
}

// SAFETY: The context owns a complete fixed-size u64 key.
unsafe impl KeyContext<u64> for CounterOp {
    fn key(&self) -> &u64 {
        &self.key
    }
}

impl ReadContext<u64, AtomicU64> for CounterOp {
    fn get(&mut self, value: &AtomicU64) {
        self.input = value.load(Ordering::Relaxed);
    }

    fn on_complete(&mut self, status: Status) {
        self.completions.set(self.completions.get() + 1);
        self.out.set(Some((status, self.input)));
    }
}

// SAFETY: put fully initializes the fixed-size AtomicU64 value; put_atomic uses atomic store.
unsafe impl UpsertContext<u64, AtomicU64> for CounterOp {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.input));
    }

    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.input, Ordering::Relaxed);
        true
    }

    fn on_complete(&mut self, status: Status) {
        self.completions.set(self.completions.get() + 1);
        self.out.set(Some((status, self.input)));
    }
}

// SAFETY: rmw_initial and rmw_copy fully initialize AtomicU64; rmw_atomic uses fetch_add.
unsafe impl RmwContext<u64, AtomicU64> for CounterOp {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.input));
    }

    fn rmw_copy(&mut self, old: &AtomicU64, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(old.load(Ordering::Relaxed) + self.input));
    }

    fn rmw_atomic(&mut self, value: &AtomicU64) -> bool {
        value.fetch_add(self.input, Ordering::Relaxed);
        true
    }

    fn on_complete(&mut self, status: Status) {
        self.completions.set(self.completions.get() + 1);
        self.out.set(Some((status, self.input)));
    }
}

// SAFETY: The tombstone size matches the fixed AtomicU64 header.
unsafe impl DeleteContext<u64> for CounterOp {
    fn on_complete(&mut self, status: Status) {
        self.completions.set(self.completions.get() + 1);
        self.out.set(Some((status, self.input)));
    }
}

fn read_faster(session: &mut Session<'_, u64, AtomicU64>, key: u64, serial: u64) -> (Status, u64) {
    let mut op = CounterOp::new(key, u64::MAX);
    let status = session.read(&mut op, serial);
    if status == Status::Pending {
        assert!(session.complete_pending(true));
        assert_eq!(op.completions.get(), 1);
        op.out.get().expect("completed")
    } else {
        (status, op.input)
    }
}

fn read_cold(
    session: &mut ColdStoreSession<'_, u64, AtomicU64>,
    key: u64,
    serial: u64,
) -> (Status, u64) {
    let mut op = CounterOp::new(key, u64::MAX);
    let status = session.read(&mut op, serial);
    if status == Status::Pending {
        assert!(session.complete_pending(true));
        assert_eq!(op.completions.get(), 1);
        op.out.get().expect("completed")
    } else {
        (status, op.input)
    }
}

fn read_f2(session: &mut F2Session<'_, u64, AtomicU64>, key: u64, serial: u64) -> (Status, u64) {
    let mut op = CounterOp::new(key, u64::MAX);
    let status = session.read(&mut op, serial);
    if status == Status::Pending {
        assert!(session.complete_pending(true));
        assert_eq!(op.completions.get(), 1);
        op.out.get().expect("completed")
    } else {
        (status, op.input)
    }
}

#[test]
fn faster_hash_matches_cpp_reference_vectors() {
    // Reference implementation directly transcribed from C++ `utility.h::Utility::FasterHash`.
    fn cpp_bytes(bytes: &[u8]) -> u64 {
        let k: u64 = 40343;
        let mut h: u64 = bytes.len() as u64;
        for &b in bytes {
            h = k.wrapping_mul(h).wrapping_add(b as u64);
        }
        k.wrapping_mul(h).rotate_right(6)
    }
    fn cpp_u64(input: u64) -> u64 {
        let mut h: u64 = 8;
        h = 40343u64.wrapping_mul(h).wrapping_add(input & 0xFFFF);
        h = 40343u64
            .wrapping_mul(h)
            .wrapping_add((input >> 16) & 0xFFFF);
        h = 40343u64
            .wrapping_mul(h)
            .wrapping_add((input >> 32) & 0xFFFF);
        h = 40343u64.wrapping_mul(h).wrapping_add(input >> 48);
        40343u64.wrapping_mul(h).rotate_right(43)
    }

    assert_eq!(faster_hash(b""), 0);
    // Independent hand-computed C++ vector: kMagicNum = 40343, len = 1, byte = 'a' (97):
    // state = 40343 * 1 + 97 = 40440; 40343 * 40440 = 0x613e_4548; rotr64(..., 6) = 0x2000_0000_0184_f915.
    assert_eq!(faster_hash(b"a"), 0x2000_0000_0184_f915);
    for sample in [
        &b""[..],
        &b"a"[..],
        &b"faster"[..],
        &b"raster-kv-parity-test-key"[..],
        &[0u8, 1, 2, 255, 128, 64],
    ] {
        assert_eq!(faster_hash(sample), cpp_bytes(sample));
    }
    for n in [0u64, 1, 42, 0x0123_4567_89ab_cdef, u64::MAX] {
        assert_eq!(faster_hash_u64(n), cpp_u64(n));
    }
    assert_ne!(faster_hash_u64(0), faster_hash_u64(1));
}

#[test]
fn top_level_core_reexports_compile_and_work() {
    // Exercise type-level accessibility of all rasterkv top-level re-exports.
    let _: Option<Address> = None;
    let _: Option<AutoCompaction> = None;
    let _: Option<AutoCompactionConfig> = None;
    let _: Option<ColdIndex> = None;
    let _: Option<ColdIndexEntry> = None;
    let _: Option<ColdIndexOutcome> = None;
    let _: Option<ColdIndexResult> = None;
    let _: Option<ColdIndexSession<'_>> = None;
    let _: Option<ColdIndexUpdate> = None;
    let _: Option<ColdStore<u64, u64>> = None;
    let _: Option<ColdStoreSession<'_, u64, u64>> = None;
    let _: Option<CompactionResult> = None;
    let _: Option<ConfigError> = None;
    let _: Option<Arc<dyn Device>> = None;
    let _: Option<DeviceOptions> = None;
    let _: Option<F2CompactionOptions> = None;
    let _: Option<F2Config> = None;
    let _: Option<F2IndexDistribution> = None;
    let _: Option<F2Kv<u64, u64>> = None;
    let _: Option<F2Session<'_, u64, u64>> = None;
    let _: Option<FileDevice> = None;
    let _: Option<GcCompleteCallback> = None;
    let _: Option<GrowCallback> = None;
    let _: Option<IndexCallback> = None;
    let _: Option<IndexStats> = None;
    let _: Option<LogCallback> = None;
    let _: Option<NullDevice> = None;
    let _: Option<ReadCacheConfig> = None;
    let _: Option<ReadOptions> = None;
    let _: Option<DeleteOptions> = None;
    let _: Option<RmwOptions> = None;
    let _: Option<RecoveryInfo> = None;
    let _: Option<SystemState> = None;
    let _: Option<TruncateCallback> = None;
    let store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
        index_buckets: 64,
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    });
    assert_eq!(store.system_state().phase, Phase::Rest);
    assert_eq!(store.system_state().action, Action::None);
    assert_eq!(store.index_stats().unwrap().primary_buckets, 64);
}

#[test]
fn faster_kv_custom_guid_sessions_uniqueness_and_recovery() {
    let dir = TestDirectory::new("api-faster-guid");
    let config = StoreConfig {
        index_buckets: 128,
        filepath: Some(dir.0.join("log")),
        checkpoint_dir: Some(dir.0.join("checkpoints")),
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    };

    let custom_zero = Guid(0);
    let custom_a = Guid(0x0123_4567_89ab_cdef_fedc_ba98_7654_3210);
    let token = {
        let store = FasterKv::<u64, AtomicU64>::open(config.clone()).unwrap();
        let s0 = store.start_session_with_guid(custom_zero);
        assert_eq!(s0.guid(), custom_zero);
        assert!(store.try_start_session_with_guid(custom_zero).is_none());
        let dup_panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = store.start_session_with_guid(custom_zero);
        }));
        assert!(dup_panic.is_err());
        drop(s0);

        // Reusable after drop.
        let s0_again = store.try_start_session_with_guid(custom_zero).unwrap();
        assert_eq!(s0_again.guid(), custom_zero);
        drop(s0_again);

        let mut sa = store.start_session_with_guid(custom_a);
        assert_eq!(sa.guid(), custom_a);
        for key in 0..32u64 {
            assert_eq!(
                sa.upsert(&mut CounterOp::new(key, key * 10), key + 1),
                Status::Ok
            );
        }
        let token = store.checkpoint(None, None).unwrap();
        assert!(sa.complete_pending(true));
        token
    };

    let mut recovered = FasterKv::<u64, AtomicU64>::open(config).unwrap();
    let info = recovered.recover(token, token).unwrap();
    assert!(info.sessions.contains(&custom_a));

    // Starting a fresh session with `custom_a` blocks `continue_session(custom_a)`
    // without losing the recovery token; once dropped, `continue_session` succeeds.
    {
        let active = recovered.start_session_with_guid(custom_a);
        assert!(recovered.continue_session(custom_a).is_none());
        drop(active);
    }
    let (mut resumed, serial) = recovered.continue_session(custom_a).unwrap();
    assert_eq!(resumed.guid(), custom_a);
    assert_eq!(serial, 32);
    assert!(recovered.continue_session(custom_a).is_none());
    assert_eq!(read_faster(&mut resumed, 5, 33), (Status::Ok, 50));
}

#[test]
fn cold_store_and_f2_custom_guid_sessions_and_recovery() {
    let cold_dir = TestDirectory::new("api-cold-guid");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let cold = ColdStore::<u64, AtomicU64>::open(
        &cold_dir.0,
        rasterkv::ColdStoreConfig {
            index_buckets: 64,
            index_log: log,
            data_log: log,
            ..Default::default()
        },
    )
    .unwrap();
    let g = Guid(42);
    let s = cold.start_session_with_guid(g);
    assert_eq!(s.guid(), g);
    assert_eq!(cold.num_active_sessions(), 1);
    assert!(cold.try_start_session_with_guid(g).is_none());
    drop(s);
    assert_eq!(cold.num_active_sessions(), 0);
    let s2 = cold.start_session();
    assert_eq!(cold.num_active_sessions(), 1);
    drop(s2);

    let f2_dir = TestDirectory::new("api-f2-guid");
    let f2_cfg = F2Config {
        hot_index_buckets: 128,
        cold_index_buckets: 128,
        hot_log: log,
        cold_log: log,
        cold_index_log: log,
        ..F2Config::new(&f2_dir.0)
    };
    let token = {
        let mut store = F2Kv::<u64, AtomicU64>::open(f2_cfg.clone()).unwrap();
        let mut session = store.start_session_with_guid(g);
        assert_eq!(session.guid(), g);
        assert!(store.try_start_session_with_guid(g).is_none());
        assert_eq!(session.upsert(&mut CounterOp::new(7, 777), 11), Status::Ok);
        drop(session);
        store.checkpoint().unwrap()
    };

    let mut reopened = F2Kv::<u64, AtomicU64>::open(f2_cfg).unwrap();
    let sessions = reopened.recover(token).unwrap();
    assert_eq!(sessions, vec![g]);
    let (mut resumed, serial) = reopened.continue_session(g).unwrap();
    assert_eq!(resumed.guid(), g);
    assert_eq!(serial, 11);
    assert_eq!(read_f2(&mut resumed, 7, 12), (Status::Ok, 777));
}

/// Probes whether `dir` resides on a filesystem that accepts unbuffered direct I/O
/// (`O_DIRECT` on Linux, `FILE_FLAG_NO_BUFFERING` with 512-byte writes on Windows).
/// On other targets `FileDevice` accepts `direct: true` and degrades gracefully,
/// so we return `true` to still exercise the `direct: true` config path.
fn supports_o_direct(dir: &std::path::Path) -> bool {
    #[cfg(target_os = "linux")]
    {
        use std::os::unix::fs::OpenOptionsExt;
        #[cfg(target_arch = "aarch64")]
        const O_DIRECT: i32 = 0o200000;
        #[cfg(not(target_arch = "aarch64"))]
        const O_DIRECT: i32 = 0o40000;

        let probe = dir.join(".o_direct_probe");
        let ok = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .custom_flags(O_DIRECT)
            .open(&probe)
            .is_ok();
        let _ = std::fs::remove_file(&probe);
        ok
    }
    #[cfg(windows)]
    {
        use std::io::Write;
        use std::os::windows::fs::OpenOptionsExt;
        const FILE_FLAG_NO_BUFFERING: u32 = 0x2000_0000;
        const FILE_FLAG_RANDOM_ACCESS: u32 = 0x1000_0000;
        const FILE_SHARE_READ: u32 = 1;
        const FILE_SHARE_WRITE: u32 = 2;
        const FILE_SHARE_DELETE: u32 = 4;

        #[repr(align(4096))]
        struct AlignedSector([u8; 512]);

        let probe = dir.join(".o_direct_probe");
        let ok = match std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .custom_flags(FILE_FLAG_NO_BUFFERING | FILE_FLAG_RANDOM_ACCESS)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE)
            .open(&probe)
        {
            Ok(mut file) => {
                let sector = AlignedSector([0u8; 512]);
                let write_ok = file.write_all(&sector.0).is_ok();
                drop(file);
                write_ok
            }
            Err(_) => false,
        };
        let _ = std::fs::remove_file(&probe);
        ok
    }
    #[cfg(not(any(target_os = "linux", windows)))]
    {
        let _ = dir;
        true
    }
}

#[test]
fn store_config_and_f2_config_device_options_and_validation() {
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };

    // Unconditional validation even when filepath is None.
    for (segment_bits, io_threads) in [(8, 2), (63, 2), (12, 0), (12, 257)] {
        let res = FasterKv::<u64, AtomicU64>::open(StoreConfig {
            device: rasterkv::DeviceOptions {
                segment_bits,
                io_threads,
                ..Default::default()
            },
            log,
            ..StoreConfig::default()
        });
        assert!(res.is_err(), "accepted ({segment_bits}, {io_threads})");
    }
    for bad_compaction in [
        AutoCompactionConfig {
            log_size_budget: 0,
            ..AutoCompactionConfig::with_budget(64 << 10)
        },
        AutoCompactionConfig {
            check_interval: Duration::ZERO,
            ..AutoCompactionConfig::with_budget(64 << 10)
        },
        AutoCompactionConfig {
            threads: 0,
            ..AutoCompactionConfig::with_budget(64 << 10)
        },
        AutoCompactionConfig {
            trigger_fraction: 0.0,
            ..AutoCompactionConfig::with_budget(64 << 10)
        },
        AutoCompactionConfig {
            compact_fraction: f64::NAN,
            ..AutoCompactionConfig::with_budget(64 << 10)
        },
        AutoCompactionConfig {
            max_compacted_bytes: 0,
            ..AutoCompactionConfig::with_budget(64 << 10)
        },
    ] {
        let res = FasterKv::<u64, AtomicU64>::open(StoreConfig {
            auto_compaction: Some(bad_compaction),
            log,
            ..StoreConfig::default()
        });
        assert!(
            res.is_err(),
            "accepted invalid compaction {bad_compaction:?}"
        );
    }

    // FasterKv::open with direct (when supported by filesystem), segment_bits=12 (4 KiB), io_threads=2.
    let dir = TestDirectory::new("api-direct-seg");
    let use_direct = supports_o_direct(&dir.0);
    let cfg = StoreConfig {
        index_buckets: 256,
        filepath: Some(dir.0.join("log")),
        checkpoint_dir: Some(dir.0.join("checkpoints")),
        device: rasterkv::DeviceOptions {
            direct: use_direct,
            segment_bits: 12,
            io_threads: 2,
            ..Default::default()
        },
        log,
        ..StoreConfig::default()
    };
    let token = {
        let store = FasterKv::<u64, AtomicU64>::open(cfg.clone()).unwrap();
        let mut session = store.start_session();
        for key in 0..1024u64 {
            assert_eq!(
                session.upsert(&mut CounterOp::new(key, key * 3), key + 1),
                Status::Ok
            );
        }
        assert!(dir.0.join("log/log.log0").is_file());
        assert!(dir.0.join("log/log.log1").is_file());
        assert_eq!(read_faster(&mut session, 0, 2000), (Status::Ok, 0));
        assert_eq!(read_faster(&mut session, 10, 2001), (Status::Ok, 30));
        let token = store.checkpoint(None, None).unwrap();
        assert!(session.complete_pending(true));
        token
    };
    let mut recovered = FasterKv::<u64, AtomicU64>::open(cfg).unwrap();
    recovered.recover(token, token).unwrap();
    let mut session = recovered.start_session();
    assert_eq!(read_faster(&mut session, 0, 1), (Status::Ok, 0));
    assert_eq!(read_faster(&mut session, 1023, 2), (Status::Ok, 3069));

    // F2Kv::open propagates direct (when supported), segment_bits=12, io_threads=2 to hot, cold data & cold index.
    let f2_dir = TestDirectory::new("api-f2-direct-seg");
    let f2_direct = supports_o_direct(&f2_dir.0);
    let f2_cfg = F2Config {
        hot_index_buckets: 128,
        cold_index_buckets: 128,
        hot_log: log,
        cold_log: log,
        cold_index_log: log,
        device: DeviceOptions {
            direct: f2_direct,
            segment_bits: 12,
            io_threads: 2,
            ..DeviceOptions::default()
        },
        ..F2Config::new(&f2_dir.0)
    };
    let f2 = F2Kv::<u64, AtomicU64>::open(f2_cfg).unwrap();
    {
        let mut s = f2.start_session();
        for key in 0..2048u64 {
            assert_eq!(
                s.upsert(&mut CounterOp::new(key, key + 5), key + 1),
                Status::Ok
            );
        }
    }
    assert!(f2_dir.0.join("hot/log.log0").is_file());
    assert!(f2_dir.0.join("hot/log.log1").is_file());
    let cut = f2.hot_compaction_limit();
    assert!(cut.page() > 0);
    assert_eq!(f2.compact_hot(cut, 2).unwrap().begin_address, cut);
    assert!(!f2_dir.0.join("hot/log.log0").exists());
    assert!(f2_dir.0.join("cold/log.log0").is_file());
    let mut s = f2.start_session();
    assert_eq!(read_f2(&mut s, 0, 1), (Status::Ok, 5));
    assert_eq!(read_f2(&mut s, 2047, 2), (Status::Ok, 2052));
}

#[test]
fn faster_kv_auto_started_compaction_lifecycle_and_drop_safety() {
    let dir = TestDirectory::new("api-faster-autocompact");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 8,
        mutable_fraction: 0.5,
    };
    let policy = AutoCompactionConfig {
        check_interval: Duration::from_millis(5),
        threads: 2,
        ..AutoCompactionConfig::with_budget(64 << 10)
    };
    let cfg = StoreConfig {
        index_buckets: 1024,
        filepath: Some(dir.0.join("log")),
        checkpoint_dir: Some(dir.0.join("checkpoints")),
        auto_compaction: Some(policy),
        // Intentionally leave log_size_budget = 0 so Session::plain remains true while
        // hlog_max_size_reached() still reflects auto_compaction.log_size_budget.
        log_size_budget: 0,
        log,
        ..StoreConfig::default()
    };

    let token = {
        let store = FasterKv::<u64, AtomicU64>::open(cfg.clone()).unwrap();
        assert!(!store.hlog_max_size_reached());
        let begin = store.begin_address();

        let mut session = store.start_session();
        let mut saw_max_reached = false;
        let mut serial = 0u64;
        // 2048 distinct keys * 24B = 48 KiB > 16 KiB mutable window so updates append
        // across rounds and push log_size past the 64 KiB budget.
        for round in 0..8u64 {
            for key in 0..2048u64 {
                serial += 1;
                let _ = session.upsert(&mut CounterOp::new(key, round), serial);
            }
            if store.hlog_max_size_reached() {
                saw_max_reached = true;
            }
            session.complete_pending(false);
        }
        assert!(session.complete_pending(true));
        let deadline = Instant::now() + Duration::from_secs(5);
        while store.begin_address() == begin && Instant::now() < deadline {
            session.refresh();
            std::thread::sleep(Duration::from_millis(5));
        }
        assert!(
            store.begin_address() > begin,
            "auto-started compaction must advance begin without spawn_auto_compaction"
        );
        assert!(saw_max_reached || store.begin_address() > begin);
        session.complete_pending_compactions();
        assert_eq!(read_faster(&mut session, 0, serial + 1), (Status::Ok, 7));
        let token = loop {
            if let Some(t) = store.checkpoint(None, None) {
                break t;
            }
            session.refresh();
            std::thread::yield_now();
        };
        assert!(session.complete_pending(true));
        drop(session);
        store.complete_pending_compactions();
        token
    };

    // Fresh store with auto_compaction configured recovers cleanly, and Drop with a
    // long check_interval wakes immediately instead of blocking for 30s.
    let long_cfg = StoreConfig {
        auto_compaction: Some(AutoCompactionConfig {
            check_interval: Duration::from_secs(30),
            ..policy
        }),
        ..cfg
    };
    let mut recovered = FasterKv::<u64, AtomicU64>::open(long_cfg).unwrap();
    recovered.recover(token, token).unwrap();
    {
        let mut s = recovered.start_session();
        assert_eq!(read_faster(&mut s, 2047, 1), (Status::Ok, 7));
    }
    let drop_start = Instant::now();
    drop(recovered);
    assert!(
        drop_start.elapsed() < Duration::from_secs(2),
        "FasterKv::drop blocked waiting on check_interval"
    );
}

#[test]
fn f2_auto_started_compaction_lifecycle_checkpoint_recover_and_drop_safety() {
    let dir = TestDirectory::new("api-f2-autocompact");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let policy = AutoCompactionConfig {
        check_interval: Duration::from_millis(5),
        threads: 2,
        ..AutoCompactionConfig::with_budget(16 << 10)
    };
    let cfg = F2Config {
        hot_index_buckets: 256,
        cold_index_buckets: 256,
        hot_log: log,
        cold_log: log,
        cold_index_log: log,
        hot_compaction: Some(policy),
        cold_compaction: Some(policy),
        ..F2Config::new(&dir.0)
    };

    let mut store = Arc::new(F2Kv::<u64, AtomicU64>::open(cfg.clone()).unwrap());
    assert!(!store.hlog_max_size_reached());
    {
        let mut session = store.start_session();
        for key in 0..1024u64 {
            assert_eq!(
                session.upsert(&mut CounterOp::new(key, key * 2), key + 1),
                Status::Ok
            );
        }
        session.complete_pending_compactions();
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while store.hot_store().begin_address().page() == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        store.hot_store().begin_address().page() > 0,
        "F2 auto-started compaction must migrate hot pages automatically"
    );
    store.complete_pending_compactions();

    // Arc::get_mut succeeds on Arc<F2Kv> even while store-owned background compaction is active,
    // and compact_hot_with_checkpoint / compact_cold_with_checkpoint pause the background worker
    // cleanly without racing self.maintenance!
    let store_mut = Arc::get_mut(&mut store)
        .expect("Weak-backed F2 background thread must not block Arc::get_mut");
    let hot_cut = store_mut.hot_compaction_limit();
    let compact_hot_res = store_mut.compact_hot_with_checkpoint(hot_cut, 2).unwrap();
    assert!(compact_hot_res.checkpoint.unwrap().is_ok());
    let cold_cut = store_mut.cold_compaction_limit();
    let compact_cold_res = store_mut.compact_cold_with_checkpoint(cold_cut, 2).unwrap();
    let token = compact_cold_res.checkpoint.unwrap().unwrap();
    drop(store);

    // Reopen with a 30s check interval: unrecovered store stays idle until recover(),
    // then resumes background compaction, and Drop exits immediately (< 2s).
    let long_cfg = F2Config {
        hot_compaction: Some(AutoCompactionConfig {
            check_interval: Duration::from_secs(30),
            ..policy
        }),
        cold_compaction: Some(AutoCompactionConfig {
            check_interval: Duration::from_secs(30),
            ..policy
        }),
        ..cfg
    };
    let mut reopened = F2Kv::<u64, AtomicU64>::open(long_cfg).unwrap();
    assert!(reopened.try_start_session().is_none());
    reopened.recover(token).unwrap();
    {
        let mut s = reopened.start_session();
        assert_eq!(read_f2(&mut s, 0, 1), (Status::Ok, 0));
        assert_eq!(read_f2(&mut s, 1023, 2), (Status::Ok, 2046));
    }
    let drop_start = Instant::now();
    drop(reopened);
    assert!(
        drop_start.elapsed() < Duration::from_secs(2),
        "F2Kv::drop blocked waiting on check_interval"
    );
}

#[test]
fn f2_diagnostics_accessors_and_compaction_options() {
    let dir = TestDirectory::new("api-f2-diag-opts");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let cfg = F2Config {
        hot_index_buckets: 128,
        cold_index_buckets: 128,
        hot_log: log,
        cold_log: log,
        cold_index_log: log,
        ..F2Config::new(&dir.0)
    };
    let store = F2Kv::<u64, AtomicU64>::open(cfg).unwrap();
    assert_eq!(store.num_active_sessions(), 0);
    assert_eq!(
        store.log_size(),
        store.hot_log_size() + store.cold_log_size()
    );

    let mut s1 = store.start_session();
    let s2 = store.start_session();
    assert_eq!(store.num_active_sessions(), 2);
    drop(s2);
    assert_eq!(store.num_active_sessions(), 1);

    // Insert keys that stay in memory (safe_head == begin), shift read-only manually,
    // and compact up to hot_read_only_compaction_limit()!
    for key in 0..32u64 {
        assert_eq!(
            s1.upsert(&mut CounterOp::new(key, key + 100), key + 1),
            Status::Ok
        );
    }
    let tail = store.hot_store().tail_address();
    store.hot_store().shift_read_only_to(tail);
    while store.hot_read_only_compaction_limit() < tail {
        s1.refresh();
        std::thread::yield_now();
    }
    assert_eq!(
        store.hot_compaction_limit(),
        store.hot_store().begin_address()
    );
    assert!(store.hot_read_only_compaction_limit() > store.hot_store().begin_address());

    // shift_begin: false copies live records to cold without advancing hot.hlog.begin.
    let begin_before = store.hot_store().begin_address();
    let no_shift = store
        .compact_hot_with_options(
            tail,
            F2CompactionOptions {
                shift_begin: false,
                threads: 2,
            },
        )
        .unwrap();
    assert_eq!(no_shift.until, tail);
    assert_eq!(no_shift.begin_address, begin_before);
    assert!(store.cold_log_size() > 0);
    assert_eq!(
        store.log_size(),
        store.hot_log_size() + store.cold_log_size()
    );

    // Now shift_begin: true advances hot.hlog.begin to tail.
    let with_shift = store
        .compact_hot_with_options(
            tail,
            F2CompactionOptions {
                shift_begin: true,
                threads: 2,
            },
        )
        .unwrap();
    assert_eq!(with_shift.begin_address, tail);
    assert_eq!(store.hot_log_size(), 0);
    assert_eq!(read_f2(&mut s1, 15, 100), (Status::Ok, 115));

    // Cold read-only compaction with shift_begin: false then true.
    let cold_tail = store.cold_store().log_size();
    assert!(cold_tail > 0);
    let cold_ro_target = store.cold_store().log_size();
    let _ = cold_ro_target;
    let cold_begin = store.cold_compaction_limit();
    let _ = cold_begin;
    // Spill cold via another batch of hot upserts + migration to test compact_cold_with_options.
    for key in 0..2048u64 {
        assert_eq!(
            s1.upsert(&mut CounterOp::new(key, key + 200), 200 + key),
            Status::Ok
        );
    }
    let hot_cut = store.hot_compaction_limit();
    if hot_cut > store.hot_store().begin_address() {
        let _ = store.compact_hot(hot_cut, 2).unwrap();
    }
    let cold_limit = store.cold_read_only_compaction_limit();
    assert!(cold_limit > Address::new(0, 64));
    let cold_no_shift = store
        .compact_cold_with_options(
            cold_limit,
            F2CompactionOptions {
                shift_begin: false,
                threads: 2,
            },
        )
        .unwrap();
    assert_eq!(cold_no_shift.begin_address, Address::new(0, 64));
    let cold_shifted = store
        .compact_cold_with_options(
            cold_limit,
            F2CompactionOptions {
                shift_begin: true,
                threads: 2,
            },
        )
        .unwrap();
    assert_eq!(cold_shifted.begin_address, cold_limit);

    // Index distribution reports both hot and cold histograms.
    let dist = store.index_distribution().unwrap();
    assert_eq!(dist.hot.values().sum::<usize>(), 128);
    assert_eq!(dist.cold.values().sum::<usize>(), 128);
    assert_eq!(read_f2(&mut s1, 0, 5000), (Status::Ok, 200));
    assert_eq!(read_f2(&mut s1, 2047, 5001), (Status::Ok, 2247));
}

#[test]
fn f2_memory_only_hot_from_toml_and_prior_catalog() {
    let dir = TestDirectory::new("api-f2-mem-hot");
    // Place a dummy `f2-checkpoints` file under root to prove memory-only hot starts
    // with `ready = true` unconditionally and does not get bricked.
    std::fs::write(dir.0.join("f2-checkpoints"), b"stale").unwrap();

    let filepath_toml = toml::Value::String(dir.0.to_string_lossy().into_owned());
    let toml = format!(
        r#"
[f2]
filepath = {filepath_toml}
segment_bits = 16
io_threads = 2

[f2.hot]
filepath = ""
[f2.hot.hlog]
in_mem_size_mb = 128
[f2.hot.index]
table_size = 128

[f2.cold]
filepath = "cold"
[f2.cold.hlog]
in_mem_size_mb = 128
mutable_fraction = 0
[f2.cold.index]
table_size = 128
in_mem_size_mb = 128
"#,
    );
    let parsed = F2Config::from_toml_str(&toml).unwrap();
    assert!(parsed.hot_dir.as_os_str().is_empty());

    // Use smaller page geometry for fast test execution while keeping hot_dir empty.
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 8,
        mutable_fraction: 0.5,
    };
    let mut store = F2Kv::<u64, AtomicU64>::open(F2Config {
        hot_log: log,
        cold_log: log,
        cold_index_log: log,
        hot_compaction: Some(AutoCompactionConfig {
            check_interval: Duration::from_millis(5),
            threads: 2,
            ..AutoCompactionConfig::with_budget(4 << 10)
        }),
        ..parsed
    })
    .unwrap();

    // Checkpointing / recovery are cleanly rejected with InvalidArgument (never panic).
    assert_eq!(store.checkpoint(), Err(Status::InvalidArgument));
    assert_eq!(store.latest_checkpoint(), Err(Status::InvalidArgument));
    assert_eq!(store.recover(Guid::new()), Err(Status::InvalidArgument));

    // Write 200 hot keys (4800B > 80% of 4 KiB budget, fits in 32 KiB hot memory),
    // shift read-only, and verify auto-compaction migrates memory-only hot read-only
    // pages to persistent cold storage.
    let mut session = store.start_session();
    for key in 0..200u64 {
        assert_eq!(
            session.upsert(&mut CounterOp::new(key, key * 7), key + 1),
            Status::Ok
        );
    }
    let tail = store.hot_store().tail_address();
    store.hot_store().shift_read_only_to(tail);
    while store.hot_read_only_compaction_limit() < tail {
        session.refresh();
        std::thread::yield_now();
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while store.hot_store().begin_address().page() == 0 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(5));
    }
    assert!(
        store.hot_store().begin_address().page() > 0,
        "memory-only hot auto-compaction must migrate up to safe_read_only"
    );
    store.complete_pending_compactions();
    // Compact any remaining partial page explicitly up to tail.
    let _ = store.compact_hot(tail, 2).unwrap();
    for key in 0..200u64 {
        assert_eq!(read_f2(&mut session, key, 300 + key), (Status::Ok, key * 7));
    }
}

#[test]
fn f2_config_with_cpp_defaults_matches_cpp_constants() {
    let cfg = F2Config::with_cpp_defaults("/tmp/f2-cpp-defaults");
    assert_eq!(cfg.hot_log.mutable_fraction, 0.6);
    assert_eq!(cfg.cold_log.mutable_fraction, 0.0);
    assert!(!cfg.device.direct);
    assert_eq!(cfg.device.segment_bits, 30);
    assert_eq!(cfg.device.io_threads, 8);

    let hot = cfg
        .hot_compaction
        .expect("hot compaction enabled by default");
    assert_eq!(hot.check_interval, Duration::from_millis(250));
    assert_eq!(hot.trigger_fraction, 0.8);
    assert_eq!(hot.compact_fraction, 0.2);
    assert_eq!(hot.max_compacted_bytes, 256 << 20);
    assert_eq!(hot.log_size_budget, 1 << 30);
    assert_eq!(hot.threads, 4);

    let cold = cfg
        .cold_compaction
        .expect("cold compaction enabled by default");
    assert_eq!(cold.check_interval, Duration::from_millis(250));
    assert_eq!(cold.trigger_fraction, 0.9);
    assert_eq!(cold.compact_fraction, 0.1);
    assert_eq!(cold.max_compacted_bytes, 1 << 30);
    assert_eq!(cold.log_size_budget, 8 << 30);
    assert_eq!(cold.threads, 4);
}

#[test]
fn cold_store_rmw_fixed_varlen_options_collisions_and_concurrency() {
    let dir = TestDirectory::new("api-cold-rmw-fixed");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let store = Arc::new(
        ColdStore::<u64, AtomicU64>::open(
            &dir.0,
            rasterkv::ColdStoreConfig {
                index_buckets: 64,
                index_log: log,
                data_log: log,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    {
        let mut s = store.start_session();
        let mut serial = 0u64;

        // Missing key with create_if_not_exists = false returns NotFound.
        serial += 1;
        let mut missing = CounterOp::new(999, 5);
        let st = s.rmw_with_options(
            &mut missing,
            serial,
            RmwOptions {
                create_if_not_exists: false,
            },
        );
        let st = if st == Status::Pending {
            assert!(s.complete_pending(true));
            assert_eq!(missing.completions.get(), 1);
            missing.out.get().unwrap().0
        } else {
            st
        };
        assert_eq!(st, Status::NotFound);

        // Initial RMW creates key; second RMW increments in memory.
        serial += 1;
        let mut init = CounterOp::new(1, 10);
        let st = s.rmw(&mut init, serial);
        if st == Status::Pending {
            assert!(s.complete_pending(true));
            assert_eq!(init.completions.get(), 1);
            assert_eq!(init.out.get().unwrap().0, Status::Ok);
        } else {
            assert_eq!(st, Status::Ok);
        }

        serial += 1;
        let mut inc = CounterOp::new(1, 7);
        let st = s.rmw(&mut inc, serial);
        if st == Status::Pending {
            assert!(s.complete_pending(true));
            assert_eq!(inc.completions.get(), 1);
            assert_eq!(inc.out.get().unwrap().0, Status::Ok);
        } else {
            assert_eq!(st, Status::Ok);
        }
        assert_eq!(read_cold(&mut s, 1, serial + 1), (Status::Ok, 17));

        // Spill key 1 to disk, then RMW on evicted disk record!
        for k in 100..900u64 {
            serial += 1;
            let mut put = CounterOp::new(k, k);
            let st = s.upsert(&mut put, serial);
            assert!(matches!(st, Status::Ok | Status::Pending));
            assert!(s.complete_pending(true));
        }
        serial += 1;
        let mut disk_inc = CounterOp::new(1, 25);
        let st = s.rmw(&mut disk_inc, serial);
        assert_eq!(st, Status::Pending);
        assert!(s.complete_pending(true));
        assert_eq!(disk_inc.completions.get(), 1);
        assert_eq!(disk_inc.out.get().unwrap().0, Status::Ok);
        assert_eq!(read_cold(&mut s, 1, serial + 1), (Status::Ok, 42));

        // Tombstoned key: create_if_not_exists = false -> NotFound; true -> recreates from initial!
        serial += 1;
        let del = CounterOp::new(1, 0);
        let st = s.delete(
            &del,
            serial,
            DeleteOptions {
                force_tombstone: true,
            },
        );
        if st == Status::Pending {
            assert!(s.complete_pending(true));
        } else {
            assert_eq!(st, Status::Ok);
        }

        serial += 1;
        let mut no_create = CounterOp::new(1, 5);
        let st = s.rmw_with_options(
            &mut no_create,
            serial,
            RmwOptions {
                create_if_not_exists: false,
            },
        );
        let st = if st == Status::Pending {
            assert!(s.complete_pending(true));
            assert_eq!(no_create.completions.get(), 1);
            no_create.out.get().unwrap().0
        } else {
            st
        };
        assert_eq!(st, Status::NotFound);

        serial += 1;
        let mut recreate = CounterOp::new(1, 99);
        let st = s.rmw(&mut recreate, serial);
        if st == Status::Pending {
            assert!(s.complete_pending(true));
            assert_eq!(recreate.completions.get(), 1);
            assert_eq!(recreate.out.get().unwrap().0, Status::Ok);
        } else {
            assert_eq!(st, Status::Ok);
        }
        assert_eq!(read_cold(&mut s, 1, serial + 1), (Status::Ok, 99));
    }

    // 4-thread concurrent RMW on shared keys: zero lost updates.
    const THREADS: usize = 4;
    const ROUNDS: u64 = 40;
    const SHARED_KEYS: u64 = 8;
    std::thread::scope(|scope| {
        for _ in 0..THREADS {
            let store = &store;
            scope.spawn(move || {
                let mut s = store.start_session();
                let mut serial = 0u64;
                for _ in 0..ROUNDS {
                    for key in 0..SHARED_KEYS {
                        serial += 1;
                        let mut op = CounterOp::new(10_000 + key, 1);
                        let st = s.rmw(&mut op, serial);
                        if st == Status::Pending {
                            assert!(s.complete_pending(true));
                            assert_eq!(op.completions.get(), 1);
                            assert_eq!(op.out.get().unwrap().0, Status::Ok);
                        } else {
                            assert_eq!(st, Status::Ok);
                        }
                    }
                }
            });
        }
    });
    let mut verify = store.start_session();
    for key in 0..SHARED_KEYS {
        assert_eq!(
            read_cold(&mut verify, 10_000 + key, key + 1),
            (Status::Ok, (THREADS as u64) * ROUNDS)
        );
    }

    // Variable-length value growth + hash-collision slot sharing (1 bucket).
    let var_dir = TestDirectory::new("api-cold-rmw-varlen");
    let var_store = ColdStore::<VarKey<true>, VarValue>::open(
        &var_dir.0,
        rasterkv::ColdStoreConfig {
            index_buckets: 1,
            index_log: log,
            data_log: log,
            ..Default::default()
        },
    )
    .unwrap();
    let mut vs = var_store.start_session();
    for key in 0..16u64 {
        let mut req = VarRequest::<true>::new(key, 73, 32);
        req.data.fill(key as u8);
        req.data[..8].copy_from_slice(&10u64.to_le_bytes());
        let st = vs.upsert(&mut req, key + 1);
        assert!(matches!(st, Status::Ok | Status::Pending));
        assert!(vs.complete_pending(true));
    }
    for key in 0..16u64 {
        let mut rmw = VarRequest::<true>::new(key, 73, 0);
        rmw.increment = 5;
        rmw.suffix.extend_from_slice(&[0xAA, 0xBB, key as u8]);
        let st = vs.rmw(&mut rmw, 100 + key);
        if st == Status::Pending {
            assert!(vs.complete_pending(true));
            assert_eq!(rmw.out.borrow_mut().take(), Some((Status::Ok, vec![])));
        } else {
            assert_eq!(st, Status::Ok);
        }
    }
    for key in 0..16u64 {
        let mut get = VarRequest::<true>::new(key, 73, 0);
        let st = vs.read(&mut get, 200 + key);
        if st == Status::Pending {
            assert!(vs.complete_pending(true));
        } else {
            ReadContext::on_complete(&mut get, st);
        }
        let (done, bytes) = get.out.borrow_mut().take().unwrap();
        assert_eq!(done, Status::Ok);
        assert_eq!(bytes.len(), 35);
        assert_eq!(u64::from_le_bytes(bytes[..8].try_into().unwrap()), 15);
        assert_eq!(&bytes[32..], &[0xAA, 0xBB, key as u8]);
    }
}

#[test]
fn session_drop_panic_safety_releases_guid_and_epoch_slot() {
    #[derive(Clone)]
    struct PanickingRead {
        key: u64,
        fired: Arc<AtomicUsize>,
    }
    // SAFETY: Owns a complete fixed-size u64 key.
    unsafe impl KeyContext<u64> for PanickingRead {
        fn key(&self) -> &u64 {
            &self.key
        }
    }
    impl ReadContext<u64, AtomicU64> for PanickingRead {
        fn get(&mut self, _: &AtomicU64) {}
        fn on_complete(&mut self, _: Status) {
            self.fired.fetch_add(1, Ordering::SeqCst);
            panic!("intentional callback panic during Session::drop");
        }
    }

    let dir = TestDirectory::new("api-drop-panic");
    let store = FasterKv::<u64, AtomicU64>::open(StoreConfig {
        index_buckets: 128,
        filepath: Some(dir.0.join("log")),
        log: LogConfig {
            page_bits: 12,
            memory_pages: 4,
            mutable_fraction: 0.5,
        },
        ..StoreConfig::default()
    })
    .unwrap();
    {
        let mut s = store.start_session();
        for key in 0..1024u64 {
            assert_eq!(s.upsert(&mut CounterOp::new(key, key), key + 1), Status::Ok);
        }
    }
    let guid = Guid(0xCAFE_BABE);
    let fired = Arc::new(AtomicUsize::new(0));
    let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let mut s = store.start_session_with_guid(guid);
        let mut req = PanickingRead {
            key: 0,
            fired: fired.clone(),
        };
        assert_eq!(s.read(&mut req, 1), Status::Pending);
        // Drop `s` without calling complete_pending -> triggers panic inside complete_pending(true).
    }));
    assert!(result.is_err());
    assert_eq!(fired.load(Ordering::SeqCst), 1);
    // Epoch slot and active GUID MUST have been released by the RAII guard!
    assert_eq!(store.num_active_sessions(), 0);
    let reused = store
        .try_start_session_with_guid(guid)
        .expect("GUID must be reusable after panicked Session::drop");
    assert_eq!(reused.guid(), guid);
    assert_eq!(store.num_active_sessions(), 1);
}
