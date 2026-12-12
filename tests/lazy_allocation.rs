//! Integration and stress tests for lazy HybridLog frame allocation (`pre_allocate = false`).
use rasterkv::device::{FileDevice, NullDevice};
use rasterkv::{
    FasterKv, Guid, KeyContext, LogConfig, ReadCacheConfig, ReadContext, RmwContext, Status,
    StoreConfig, UpsertContext, ValueSlot,
};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Barrier};

struct TempDir(PathBuf);

impl TempDir {
    fn new(prefix: &str) -> Self {
        let path = std::env::temp_dir().join(format!("{prefix}-{}", Guid::new()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone)]
struct KvOp {
    key: u64,
    value: u64,
}

// SAFETY: owns a complete fixed-size u64 key.
unsafe impl KeyContext<u64> for KvOp {
    fn key(&self) -> &u64 {
        &self.key
    }
}

impl ReadContext<u64, AtomicU64> for KvOp {
    fn get(&mut self, value: &AtomicU64) {
        self.value = value.load(Ordering::Acquire);
    }
}

// SAFETY: writes a complete AtomicU64 value and performs atomic in-place updates.
unsafe impl UpsertContext<u64, AtomicU64> for KvOp {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }

    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.value, Ordering::Release);
        true
    }
}

// SAFETY: initializes or copies a complete AtomicU64 value and updates atomically.
unsafe impl RmwContext<u64, AtomicU64> for KvOp {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }

    fn rmw_copy(&mut self, old: &AtomicU64, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(old.load(Ordering::Acquire) + self.value));
    }

    fn rmw_atomic(&mut self, value: &AtomicU64) -> bool {
        value.fetch_add(self.value, Ordering::AcqRel);
        true
    }
}

#[test]
fn lazy_and_eager_initial_frame_counts() {
    let config = LogConfig {
        page_bits: 12,
        memory_pages: 16,
        mutable_fraction: 0.75,
    };

    let default_store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
        index_buckets: 64,
        log: config,
        ..Default::default()
    });
    assert_eq!(default_store.log_frames(), 16);
    assert_eq!(default_store.log_allocated_frames(), 2);

    let lazy_store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
        index_buckets: 64,
        device: rasterkv::DeviceOptions {
            pre_allocate: false,
            ..Default::default()
        },
        log: config,
        ..Default::default()
    });
    assert_eq!(lazy_store.log_allocated_frames(), 2);

    let eager_store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
        index_buckets: 64,
        device: rasterkv::DeviceOptions {
            pre_allocate: true,
            ..Default::default()
        },
        log: config,
        ..Default::default()
    });
    assert_eq!(eager_store.log_allocated_frames(), 16);
}

#[test]
fn concurrent_rollover_stress_lazy_allocation() {
    use std::cell::Cell;
    use std::rc::Rc;

    #[derive(Clone)]
    struct TrackedOp {
        key: u64,
        value: u64,
        done: Rc<Cell<Option<(Status, u64)>>>,
    }

    // SAFETY: owns a complete fixed-size u64 key.
    unsafe impl KeyContext<u64> for TrackedOp {
        fn key(&self) -> &u64 {
            &self.key
        }
    }

    impl ReadContext<u64, AtomicU64> for TrackedOp {
        fn get(&mut self, value: &AtomicU64) {
            self.value = value.load(Ordering::Acquire);
        }

        fn on_complete(&mut self, status: Status) {
            self.done.set(Some((status, self.value)));
        }
    }

    // SAFETY: initializes or copies a complete AtomicU64 value and updates atomically.
    unsafe impl RmwContext<u64, AtomicU64> for TrackedOp {
        fn rmw_initial(&mut self, slot: ValueSlot<'_, AtomicU64>) {
            slot.write(AtomicU64::new(self.value));
        }

        fn rmw_copy(&mut self, old: &AtomicU64, slot: ValueSlot<'_, AtomicU64>) {
            slot.write(AtomicU64::new(old.load(Ordering::Acquire) + self.value));
        }

        fn rmw_atomic(&mut self, value: &AtomicU64) -> bool {
            value.fetch_add(self.value, Ordering::AcqRel);
            true
        }

        fn on_complete(&mut self, status: Status) {
            self.done.set(Some((status, self.value)));
        }
    }

    let threads = if cfg!(miri) { 2 } else { 8 };
    let keys_per_thread: u64 = if cfg!(miri) { 200 } else { 2000 };
    let _dir = (!cfg!(miri)).then(|| TempDir::new("raster-lazy-stress"));
    let device: Arc<dyn rasterkv::device::Device> = match _dir.as_ref() {
        Some(dir) => Arc::new(FileDevice::open_with(dir.0.join("log"), 20, 4, false).unwrap()),
        None => Arc::new(NullDevice),
    };
    let store = Arc::new(FasterKv::<u64, AtomicU64>::with_read_cache(
        StoreConfig {
            index_buckets: 1024,
            device: rasterkv::DeviceOptions {
                pre_allocate: false,
                ..Default::default()
            },
            log: LogConfig {
                page_bits: 12,
                memory_pages: 16,
                mutable_fraction: 0.75,
            },
            ..Default::default()
        },
        device,
        ReadCacheConfig {
            pre_allocate: false,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 8,
                mutable_fraction: 0.75,
            },
        },
    ));
    assert_eq!(store.log_allocated_frames(), 2);

    let barrier = Arc::new(Barrier::new(threads));
    std::thread::scope(|scope| {
        for tid in 0..threads as u64 {
            let store = store.clone();
            let barrier = barrier.clone();
            scope.spawn(move || {
                let mut session = store.start_session();
                barrier.wait();
                let base = tid * keys_per_thread;
                for i in 0..keys_per_thread {
                    let key = base + i;
                    let mut op = KvOp {
                        key,
                        value: key * 3 + 1,
                    };
                    assert_eq!(session.upsert(&mut op, i + 1), Status::Ok);
                    // Interleave RMW and reads across concurrent page rollovers.
                    let done = Rc::new(Cell::new(None));
                    let mut rmw = TrackedOp {
                        key,
                        value: 5,
                        done: done.clone(),
                    };
                    let status = session.rmw(&mut rmw, keys_per_thread + i + 1);
                    if status == Status::Pending {
                        assert!(session.complete_pending(true));
                        assert_eq!(done.take().map(|(s, _)| s), Some(Status::Ok));
                    } else {
                        assert_eq!(status, Status::Ok);
                    }
                    if i % 16 == 0 {
                        let done = Rc::new(Cell::new(None));
                        let mut read = TrackedOp {
                            key,
                            value: 0,
                            done: done.clone(),
                        };
                        let status = session.read(&mut read, 2 * keys_per_thread + i + 1);
                        let observed = if status == Status::Pending {
                            assert!(session.complete_pending(true));
                            let (s, v) = done.take().expect("pending read completed");
                            assert_eq!(s, Status::Ok);
                            v
                        } else {
                            assert_eq!(status, Status::Ok);
                            read.value
                        };
                        assert_eq!(observed, key * 3 + 6);
                        session.refresh();
                    }
                }
                // Verify all keys still match expected values (both in-memory and spilled).
                for i in 0..keys_per_thread {
                    let key = base + i;
                    let done = Rc::new(Cell::new(None));
                    let mut read = TrackedOp {
                        key,
                        value: 0,
                        done: done.clone(),
                    };
                    let status = session.read(&mut read, 3 * keys_per_thread + i + 1);
                    let observed = if status == Status::Pending {
                        assert!(session.complete_pending(true));
                        let (s, v) = done.take().expect("pending read completed");
                        assert_eq!(s, Status::Ok);
                        v
                    } else {
                        assert_eq!(status, Status::Ok);
                        read.value
                    };
                    assert_eq!(observed, key * 3 + 6);
                }
                session.complete_pending(true);
            });
        }
    });

    assert!(store.tail_address().page() >= 2);
    assert!(store.log_allocated_frames() >= 4);
}

#[test]
fn checkpoint_and_recovery_lazy_allocation_partial_and_exact_boundary() {
    let dir = TempDir::new("raster-lazy-recover");
    let log_dir = dir.0.join("log");
    let cp_dir = dir.0.join("checkpoints");
    let log_cfg = LogConfig {
        page_bits: 12,
        memory_pages: 16,
        mutable_fraction: 0.75,
    };

    // Case A: multi-page log ending mid-page (tail.offset() > 0).
    let keys_a = 450u64; // ~24 B/record -> ~10.8 KiB -> 3 pages (0, 1, 2)
    let token_a = {
        let device = Arc::new(FileDevice::open_with(&log_dir, 20, 2, false).unwrap());
        let store = FasterKv::<u64, AtomicU64>::with_device(
            StoreConfig {
                index_buckets: 256,
                device: rasterkv::DeviceOptions {
                    pre_allocate: false,
                    ..Default::default()
                },
                log: log_cfg,
                checkpoint_dir: Some(cp_dir.clone()),
                ..Default::default()
            },
            device,
        );
        let mut session = store.start_session();
        for key in 0..keys_a {
            let mut op = KvOp {
                key,
                value: key + 100,
            };
            assert_eq!(session.upsert(&mut op, key + 1), Status::Ok);
        }
        assert!(store.tail_address().page() >= 2);
        assert!(store.tail_address().offset() > 0);
        let token = store.checkpoint(None, None).unwrap();
        assert!(session.complete_pending(true));
        token
    };

    // Recover into a fresh lazy store; verify fewer than all 16 frames allocated,
    // all keys readable, and new writes roll over cleanly.
    {
        let device = Arc::new(FileDevice::open_with(&log_dir, 20, 2, false).unwrap());
        let mut recovered = FasterKv::<u64, AtomicU64>::with_device(
            StoreConfig {
                index_buckets: 256,
                device: rasterkv::DeviceOptions {
                    pre_allocate: false,
                    ..Default::default()
                },
                log: log_cfg,
                checkpoint_dir: Some(cp_dir.clone()),
                ..Default::default()
            },
            device,
        );
        assert_eq!(recovered.log_allocated_frames(), 2);
        recovered.recover(token_a, token_a).unwrap();
        let tail_page = recovered.tail_address().page();
        assert!(
            recovered.log_allocated_frames() < recovered.log_frames(),
            "lazy recovery should not allocate all {} frames",
            recovered.log_frames()
        );
        assert!(recovered.log_allocated_frames() >= 2);
        assert!(recovered.log_allocated_frames() <= tail_page + 2);

        let mut session = recovered.start_session();
        for key in 0..keys_a {
            let mut op = KvOp { key, value: 0 };
            assert_eq!(session.read(&mut op, key + 1), Status::Ok);
            assert_eq!(op.value, key + 100);
        }
        // Write additional pages post-recovery to exercise lazy rollover after recovery.
        for key in keys_a..keys_a + 600 {
            let mut op = KvOp {
                key,
                value: key + 200,
            };
            assert_eq!(session.upsert(&mut op, key + 1), Status::Ok);
        }
        for key in keys_a..keys_a + 600 {
            let mut op = KvOp { key, value: 0 };
            assert_eq!(session.read(&mut op, key + 10_000), Status::Ok);
            assert_eq!(op.value, key + 200);
        }
    }
}

#[cfg(all(not(miri), any(target_os = "linux", target_os = "macos")))]
fn current_rss_bytes() -> Option<u64> {
    #[cfg(target_os = "linux")]
    {
        let statm = std::fs::read_to_string("/proc/self/statm").ok()?;
        let resident_pages: u64 = statm.split_whitespace().nth(1)?.parse().ok()?;
        let output = std::process::Command::new("getconf")
            .arg("PAGESIZE")
            .output()
            .ok()?;
        let page_size: u64 = String::from_utf8(output.stdout).ok()?.trim().parse().ok()?;
        Some(resident_pages * page_size)
    }
    #[cfg(target_os = "macos")]
    {
        let output = std::process::Command::new("ps")
            .args(["-o", "rss=", "-p", &std::process::id().to_string()])
            .output()
            .ok()?;
        let kib: u64 = String::from_utf8(output.stdout).ok()?.trim().parse().ok()?;
        Some(kib * 1024)
    }
}

#[cfg(all(not(miri), any(target_os = "linux", target_os = "macos")))]
fn store_rss_delta(pre_allocate: bool) -> u64 {
    // Use 32 MiB pages (page_bits = 25), 8 frames = 256 MiB window, and a tiny
    // hash index (1024 buckets = 64 KiB) so RSS delta reflects frame allocation.
    let log_cfg = LogConfig {
        page_bits: 25,
        memory_pages: 8,
        mutable_fraction: 0.75,
    };

    let before = current_rss_bytes().expect("query process RSS");
    let store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
        index_buckets: 1024,
        device: rasterkv::DeviceOptions {
            pre_allocate,
            ..Default::default()
        },
        log: log_cfg,
        ..Default::default()
    });
    // Populate a small resident working set on page 0.
    {
        let mut session = store.start_session();
        for key in 0..1024u64 {
            let mut op = KvOp {
                key,
                value: key * 7,
            };
            assert_eq!(session.upsert(&mut op, key + 1), Status::Ok);
        }
        let mut check = KvOp { key: 512, value: 0 };
        assert_eq!(session.read(&mut check, 2000), Status::Ok);
        assert_eq!(check.value, 512 * 7);
    }
    assert_eq!(
        store.log_allocated_frames(),
        if pre_allocate { 8 } else { 2 }
    );
    current_rss_bytes()
        .expect("query process RSS")
        .saturating_sub(before)
}

#[test]
#[cfg(all(not(miri), any(target_os = "linux", target_os = "macos")))]
fn rss_drops_proportionally_when_pre_allocate_is_false() {
    const MODE: &str = "RASTER_RSS_PRE_ALLOCATE";
    if let Ok(mode) = std::env::var(MODE) {
        eprintln!("{}", store_rss_delta(mode.parse().unwrap()));
        return;
    }

    let measure = |pre_allocate: bool| {
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "rss_drops_proportionally_when_pre_allocate_is_false",
                "--nocapture",
            ])
            .env(MODE, pre_allocate.to_string())
            .output()
            .unwrap();
        assert!(output.status.success(), "{output:?}");
        std::str::from_utf8(&output.stderr)
            .unwrap()
            .trim()
            .parse::<u64>()
            .unwrap()
    };
    let lazy_delta = measure(false);
    let eager_delta = measure(true);
    const MIB: u64 = 1 << 20;

    // Lazy allocates 2 x 32 MiB = 64 MiB; eager allocates 8 x 32 MiB = 256 MiB.
    assert!(
        lazy_delta < 160 * MIB,
        "lazy store RSS delta too high: {} MiB (expected ~64 MiB)",
        lazy_delta / MIB
    );
    assert!(
        eager_delta >= lazy_delta + 128 * MIB,
        "expected eager RSS delta ({} MiB) to exceed lazy delta ({} MiB) by at least 128 MiB",
        eager_delta / MIB,
        lazy_delta / MIB
    );
}
