//! Integration and stress tests for lazy HybridLog frame allocation (`pre_allocate = false`).
use raster::core::address::Address;
use raster::core::device::{FileDevice, NullDevice};
use raster::core::epoch::LightEpoch;
use raster::core::guid::Guid;
use raster::core::hlog::{Allocation, FIRST_VALID_OFFSET, HybridLog, LogConfig};
use raster::core::{
    FasterKv, KeyContext, ReadCacheConfig, ReadContext, RmwContext, Status, StoreConfig,
    UpsertContext, ValueSlot,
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
    let epoch = Arc::new(LightEpoch::new());
    let config = LogConfig {
        page_bits: 12,
        memory_pages: 16,
        mutable_fraction: 0.75,
    };

    let default_log = HybridLog::new(config, epoch.clone(), Arc::new(NullDevice));
    assert_eq!(default_log.frames(), 16);
    assert_eq!(default_log.allocated_frames(), 2);

    let lazy_log = HybridLog::with_pre_allocate(config, false, epoch.clone(), Arc::new(NullDevice));
    assert_eq!(lazy_log.frames(), 16);
    assert_eq!(lazy_log.allocated_frames(), 2);

    let eager_log = HybridLog::with_pre_allocate(config, true, epoch, Arc::new(NullDevice));
    assert_eq!(eager_log.frames(), 16);
    assert_eq!(eager_log.allocated_frames(), 16);

    let lazy_store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
        index_buckets: 64,
        pre_allocate: false,
        log: config,
        ..Default::default()
    });
    assert_eq!(lazy_store.hlog.allocated_frames(), 2);

    let eager_store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
        index_buckets: 64,
        pre_allocate: true,
        log: config,
        ..Default::default()
    });
    assert_eq!(eager_store.hlog.allocated_frames(), 16);
}

#[test]
fn progressive_page_rollover_allocates_k_plus_two_and_wraps_cleanly() {
    let epoch = Arc::new(LightEpoch::new());
    let log = HybridLog::with_pre_allocate(
        LogConfig {
            page_bits: 12,
            memory_pages: 8,
            mutable_fraction: 0.5,
        },
        false,
        epoch.clone(),
        Arc::new(NullDevice),
    );
    let slot = epoch.reserve().unwrap();
    epoch.protect(&slot);

    assert_eq!(log.allocated_frames(), 2);
    // Page 0 starts at FIRST_VALID_OFFSET (64); fill page 0 completely.
    let first = match log.allocate(log.page_size() - FIRST_VALID_OFFSET) {
        Allocation::Ok(addr) => addr,
        _ => panic!("expected page 0 allocation"),
    };
    assert_eq!(first, Address::new(0, FIRST_VALID_OFFSET));
    assert_eq!(log.allocated_frames(), 2);

    // Fill pages 0..20 (more than two full ring wraps of 8 frames).
    for page in 0..20u64 {
        // Trigger page-full on `page` and open `page + 1`.
        match log.allocate(64) {
            Allocation::PageFull(full) => {
                assert_eq!(full, page);
                while !log.new_page(full) {
                    epoch.protect_and_drain(&slot);
                }
            }
            _ => panic!("expected page {page} to be full"),
        }
        // Opening `page + 1` pre-allocates `page + 2`, capping at `frames() == 8`.
        let expected_frames = (page + 3).min(log.frames());
        assert_eq!(log.allocated_frames(), expected_frames);

        // Allocate the entire newly opened page and verify it is zeroed before writing.
        let addr = match log.allocate(log.page_size()) {
            Allocation::Ok(addr) => addr,
            _ => panic!("expected full-page allocation on page {}", page + 1),
        };
        assert_eq!(addr, Address::new(page + 1, 0));
        // SAFETY: `addr` is freshly allocated and exclusively owned by this test.
        unsafe {
            let slice = std::slice::from_raw_parts_mut(log.get(addr), log.page_size() as usize);
            assert!(
                slice.iter().all(|&b| b == 0),
                "frame for page {} was not zeroed",
                page + 1
            );
            slice.fill(((page + 1) % 251) as u8 + 1);
        }
        epoch.protect_and_drain(&slot);
    }

    assert_eq!(log.allocated_frames(), 8);
    assert!(log.safe_head.load().page() >= 12);
    epoch.release(slot);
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
    let device: Arc<dyn raster::core::device::Device> = match _dir.as_ref() {
        Some(dir) => Arc::new(FileDevice::open_with(dir.0.join("log"), 20, 4, false).unwrap()),
        None => Arc::new(NullDevice),
    };
    let store = Arc::new(FasterKv::<u64, AtomicU64>::with_read_cache(
        StoreConfig {
            index_buckets: 1024,
            pre_allocate: false,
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
    assert_eq!(store.hlog.allocated_frames(), 2);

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

    assert!(store.hlog.tail().page() >= 2);
    assert!(store.hlog.allocated_frames() >= 4);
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
                pre_allocate: false,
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
        assert!(store.hlog.tail().page() >= 2);
        assert!(store.hlog.tail().offset() > 0);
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
                pre_allocate: false,
                log: log_cfg,
                checkpoint_dir: Some(cp_dir.clone()),
                ..Default::default()
            },
            device,
        );
        assert_eq!(recovered.hlog.allocated_frames(), 2);
        recovered.recover(token_a, token_a).unwrap();
        let tail_page = recovered.hlog.tail().page();
        assert!(
            recovered.hlog.allocated_frames() < recovered.hlog.frames(),
            "lazy recovery should not allocate all {} frames",
            recovered.hlog.frames()
        );
        assert!(recovered.hlog.allocated_frames() >= 2);
        assert!(recovered.hlog.allocated_frames() <= tail_page + 2);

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

    // Case B: log ending at an exact page boundary (tail = Address::new(4, 0)).
    let dir_b = TempDir::new("raster-lazy-recover-exact");
    let log_dir_b = dir_b.0.join("log");
    let cp_dir_b = dir_b.0.join("checkpoints");
    let token_b = {
        let device = Arc::new(FileDevice::open_with(&log_dir_b, 20, 2, false).unwrap());
        let store = FasterKv::<u64, AtomicU64>::with_device(
            StoreConfig {
                index_buckets: 256,
                pre_allocate: false,
                log: log_cfg,
                checkpoint_dir: Some(cp_dir_b.clone()),
                ..Default::default()
            },
            device,
        );
        let mut session = store.start_session();
        // Record<u64, AtomicU64> is 24 bytes.
        // Page 0: 4096 - 64 = 4032 bytes = 168 * 24 bytes (exact fit!).
        // Pages 1..3: 4096 / 24 = 170 records (4080 bytes) + 16 bytes unused;
        // then we advance explicitly until tail reaches page 4 offset 0.
        let mut key = 0u64;
        while store.hlog.tail().page() < 4 {
            let mut op = KvOp {
                key,
                value: key + 500,
            };
            assert_eq!(session.upsert(&mut op, key + 1), Status::Ok);
            key += 1;
        }
        // Advance cleanly to the start of page 5 (tail.offset() == 0).
        let current_page = store.hlog.tail().page();
        let remaining = store.hlog.page_size() - store.hlog.tail().offset();
        // Fill remaining space on `current_page` via raw allocation so `new_page`
        // lands exactly at `(current_page + 1, 0)`.
        assert!(matches!(store.hlog.allocate(remaining), Allocation::Ok(_)));
        assert!(store.hlog.new_page(current_page));
        assert_eq!(store.hlog.tail(), Address::new(current_page + 1, 0));

        let token = store.checkpoint(None, None).unwrap();
        assert!(session.complete_pending(true));
        token
    };

    {
        let device = Arc::new(FileDevice::open_with(&log_dir_b, 20, 2, false).unwrap());
        let mut recovered = FasterKv::<u64, AtomicU64>::with_device(
            StoreConfig {
                index_buckets: 256,
                pre_allocate: false,
                log: log_cfg,
                checkpoint_dir: Some(cp_dir_b),
                ..Default::default()
            },
            device,
        );
        recovered.recover(token_b, token_b).unwrap();
        assert_eq!(recovered.hlog.tail().offset(), 0);
        let recovered_page = recovered.hlog.tail().page();
        assert!(recovered_page >= 5);
        assert!(recovered.hlog.allocated_frames() < recovered.hlog.frames());

        // Immediate write at the exact page boundary must succeed without null deref.
        let mut session = recovered.start_session();
        let mut op = KvOp {
            key: 99_999,
            value: 4242,
        };
        assert_eq!(session.upsert(&mut op, 1), Status::Ok);
        let mut read = KvOp {
            key: 99_999,
            value: 0,
        };
        assert_eq!(session.read(&mut read, 2), Status::Ok);
        assert_eq!(read.value, 4242);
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

#[test]
#[cfg(all(not(miri), any(target_os = "linux", target_os = "macos")))]
fn rss_drops_proportionally_when_pre_allocate_is_false() {
    // Use 32 MiB pages (page_bits = 25), 8 frames = 256 MiB window, and a tiny
    // hash index (1024 buckets = 64 KiB) so RSS delta reflects frame allocation.
    let log_cfg = LogConfig {
        page_bits: 25,
        memory_pages: 8,
        mutable_fraction: 0.75,
    };

    let rss_before_lazy = current_rss_bytes().expect("query process RSS");
    let lazy_store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
        index_buckets: 1024,
        pre_allocate: false,
        log: log_cfg,
        ..Default::default()
    });
    // Populate a small resident working set on page 0.
    {
        let mut session = lazy_store.start_session();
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
    assert_eq!(lazy_store.hlog.allocated_frames(), 2);
    let rss_after_lazy = current_rss_bytes().expect("query process RSS");

    // Keep `lazy_store` alive while constructing `eager_store` so the allocator
    // cannot recycle `lazy_store`'s frames when measuring eager RSS delta.
    let eager_store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
        index_buckets: 1024,
        pre_allocate: true,
        log: log_cfg,
        ..Default::default()
    });
    assert_eq!(eager_store.hlog.allocated_frames(), 8);
    let rss_after_eager = current_rss_bytes().expect("query process RSS");

    let lazy_delta = rss_after_lazy.saturating_sub(rss_before_lazy);
    let eager_delta = rss_after_eager.saturating_sub(rss_after_lazy);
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

    drop(eager_store);
    drop(lazy_store);
}
