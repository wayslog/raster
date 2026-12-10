//! Integration tests for Issue #45:
//! - Runtime-agnostic `Future` / `Waker` adapters and non-busy-spin `complete_pending_wait`
//!   across `Session`, `ColdIndexSession`, `ColdStoreSession`, and `F2Session`.
//! - `FasterKv::set_refresh_callback` and `F2Kv::set_refresh_callback`.
//! - `--features stats` (`serde::Serialize`, `LatencyHistogram`, `MaintenanceStats`, `reset_stats`).
//! - `--features tracing` cold-path operational instrumentation.
//! - Offline checkpoint inspector (`inspect_path` and `raster-inspect [--json]`).

use raster::device::{Device, ReadCallback, WriteCallback};
use raster::inspect::{ArtifactKind, inspect_path};
use raster::{
    Address, ColdIndex, ColdIndexConfig, ColdIndexEntry, ColdIndexUpdate, ColdStore,
    ColdStoreConfig, DeleteContext, F2CheckpointPhase, F2Config, F2Kv, FasterKv, Key, KeyContext,
    LogConfig, ReadContext, RmwContext, Status, StoreConfig, UpsertContext, ValueSlot,
};
use std::cell::Cell;
use std::collections::BTreeMap;
use std::fs;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Command;
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

struct TempDir(PathBuf);

impl TempDir {
    fn new(tag: &str) -> Self {
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let id = SEQ.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("raster-t45-{tag}-{}-{id}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

#[derive(Clone)]
struct U64Op {
    key: u64,
    value: u64,
    out: Rc<Cell<Option<(Status, u64)>>>,
}

impl U64Op {
    fn new(key: u64, value: u64) -> Self {
        Self {
            key,
            value,
            out: Rc::default(),
        }
    }
}

// SAFETY: Fixed-size integer key owned by the context.
unsafe impl KeyContext<u64> for U64Op {
    fn key(&self) -> &u64 {
        &self.key
    }
}

impl ReadContext<u64, u64> for U64Op {
    fn get(&mut self, value: &u64) {
        self.value = *value;
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: Fixed-size `u64` value fully initialized in `put`.
unsafe impl UpsertContext<u64, u64> for U64Op {
    fn put(&mut self, slot: ValueSlot<'_, u64>) {
        slot.write(self.value);
    }

    fn put_atomic(&mut self, _: &u64) -> bool {
        false
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: Fixed-size `u64` value fully initialized in `rmw_initial` / `rmw_copy`.
unsafe impl RmwContext<u64, u64> for U64Op {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, u64>) {
        slot.write(self.value);
    }

    fn rmw_copy(&mut self, old: &u64, slot: ValueSlot<'_, u64>) {
        slot.write(old.wrapping_add(self.value));
    }

    fn rmw_atomic(&mut self, _: &u64) -> bool {
        false
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: Fixed-size key and value layout.
unsafe impl DeleteContext<u64> for U64Op {
    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

/// Minimal thread-parking executor that counts `polls` and `wakes` to verify
/// genuine `Waker`-driven wakeups (zero busy-spinning).
struct TestWaker {
    woken: Mutex<bool>,
    cvar: Condvar,
    wakes: AtomicUsize,
}

impl TestWaker {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            woken: Mutex::new(false),
            cvar: Condvar::new(),
            wakes: AtomicUsize::new(0),
        })
    }

    fn wait(&self, timeout: Duration) -> bool {
        let mut guard = self.woken.lock().unwrap();
        let deadline = Instant::now() + timeout;
        while !*guard {
            let Some(rem) = deadline.checked_duration_since(Instant::now()) else {
                return false;
            };
            let (next, res) = self.cvar.wait_timeout(guard, rem).unwrap();
            guard = next;
            if res.timed_out() && !*guard {
                return false;
            }
        }
        *guard = false;
        true
    }
}

impl Wake for TestWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.wakes.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.woken.lock().unwrap();
        *guard = true;
        self.cvar.notify_all();
    }
}

fn block_on_counting<F: Future>(fut: F, timeout: Duration) -> (F::Output, usize, usize) {
    let mut fut = std::pin::pin!(fut);
    let signal = TestWaker::new();
    let waker = Waker::from(signal.clone());
    let mut cx = Context::from_waker(&waker);
    let mut polls = 0usize;
    let deadline = Instant::now() + timeout;
    loop {
        polls += 1;
        if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
            return (out, polls, signal.wakes.load(Ordering::Relaxed));
        }
        let rem = deadline
            .checked_duration_since(Instant::now())
            .expect("future timed out waiting for wakeup");
        assert!(
            signal.wait(rem),
            "future did not wake within {timeout:?} (polls={polls})"
        );
    }
}

/// In-memory device whose reads can be gated by a manual release latch so tests
/// deterministically observe `Poll::Pending`, `complete_pending_wait` timeouts,
/// and exact `Waker` wakeups.
struct GatedAsyncDevice {
    pages: Mutex<BTreeMap<u64, Vec<u8>>>,
    gate: Arc<(Mutex<bool>, Condvar)>,
}

impl GatedAsyncDevice {
    fn new() -> (Arc<Self>, Arc<(Mutex<bool>, Condvar)>) {
        let gate = Arc::new((Mutex::new(false), Condvar::new()));
        let dev = Arc::new(Self {
            pages: Mutex::new(BTreeMap::new()),
            gate: gate.clone(),
        });
        (dev, gate)
    }

    fn set_gated(gate: &(Mutex<bool>, Condvar), gated: bool) {
        let mut g = gate.0.lock().unwrap();
        *g = gated;
        if !gated {
            gate.1.notify_all();
        }
    }
}

impl Device for GatedAsyncDevice {
    unsafe fn write_async(&self, offset: u64, data: *const u8, len: usize, done: WriteCallback) {
        // SAFETY: Caller guarantees `data..data + len` is valid until `done` runs.
        let bytes = unsafe { std::slice::from_raw_parts(data, len) }.to_vec();
        self.pages.lock().unwrap().insert(offset, bytes);
        done(Ok(()));
    }

    fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
        let data = {
            let pages = self.pages.lock().unwrap();
            let mut out = vec![0u8; len];
            for (&base, buf) in pages.iter() {
                let end = base + buf.len() as u64;
                let req_end = offset + len as u64;
                if end <= offset || base >= req_end {
                    continue;
                }
                let start = offset.max(base);
                let stop = req_end.min(end);
                let src_start = (start - base) as usize;
                let dst_start = (start - offset) as usize;
                let n = (stop - start) as usize;
                out[dst_start..dst_start + n].copy_from_slice(&buf[src_start..src_start + n]);
            }
            out
        };
        let gate = self.gate.clone();
        std::thread::spawn(move || {
            let mut g = gate.0.lock().unwrap();
            while *g {
                g = gate.1.wait(g).unwrap();
            }
            drop(g);
            done(Ok(data));
        });
    }

    fn sync(&self) -> io::Result<()> {
        Ok(())
    }
}

const SMALL_LOG: LogConfig = LogConfig {
    page_bits: 12,
    memory_pages: 4,
    mutable_fraction: 0.5,
};

#[test]
fn session_complete_pending_future_wakes_without_busy_spin_and_clears_waker_on_drop() {
    let (dev, gate) = GatedAsyncDevice::new();
    let store = FasterKv::<u64, u64>::with_device(
        StoreConfig {
            index_buckets: 1024,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        dev,
    );
    let mut s = store.start_session();
    // Write enough keys so early keys spill to disk.
    for k in 0..800u64 {
        let mut op = U64Op::new(k, k * 10);
        assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
        if k % 64 == 0 {
            s.refresh();
        }
    }
    assert!(store.head_address() > Address::new(0, 64));

    // Gate reads so the pending read stays in flight until released.
    GatedAsyncDevice::set_gated(&gate, true);
    let mut read_op = U64Op::new(1, 0);
    let out = read_op.out.clone();
    assert_eq!(s.read(&mut read_op, 900), Status::Pending);

    // 1. Test Future::Drop cleans up stored Waker arc immediately.
    let drop_waker_arc = TestWaker::new();
    {
        let waker = Waker::from(drop_waker_arc.clone());
        let mut cx = Context::from_waker(&waker);
        let mut fut = s.complete_pending_future();
        assert!(Pin::new(&mut fut).poll(&mut cx).is_pending());
        // Strong count: `drop_waker_arc` + `waker` + notifier's stored clone == 3.
        assert_eq!(Arc::strong_count(&drop_waker_arc), 3);
        drop(fut);
        // Dropping the future clears the notifier's waker -> count drops to 2.
        assert_eq!(Arc::strong_count(&drop_waker_arc), 2);
    }
    assert_eq!(Arc::strong_count(&drop_waker_arc), 1);

    // 2. Test complete_pending_wait with ZERO and short timeout while gated.
    assert!(!s.complete_pending_wait(Some(Duration::ZERO)));
    assert!(!s.complete_pending_wait(Some(Duration::from_millis(10))));

    // 3. Release the gate from a background thread after 25ms and await the Future.
    let gate_release = gate.clone();
    let releaser = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(25));
        GatedAsyncDevice::set_gated(&gate_release, false);
    });
    let ((), polls, wakes) = block_on_counting(s.complete_pending_future(), Duration::from_secs(5));
    releaser.join().unwrap();

    assert_eq!(out.get(), Some((Status::Ok, 10)));
    assert!(wakes >= 1, "expected at least one Waker notification");
    assert!(
        polls <= 4,
        "expected Waker-driven completion without busy spinning, got {polls} polls"
    );

    // 4. Test complete_pending_wait with Duration::MAX (no Instant overflow panic).
    GatedAsyncDevice::set_gated(&gate, true);
    let mut read_op2 = U64Op::new(2, 0);
    let out2 = read_op2.out.clone();
    assert_eq!(s.read(&mut read_op2, 901), Status::Pending);
    let gate_release2 = gate.clone();
    let releaser2 = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(15));
        GatedAsyncDevice::set_gated(&gate_release2, false);
    });
    assert!(s.complete_pending_wait(Some(Duration::MAX)));
    releaser2.join().unwrap();
    assert_eq!(out2.get(), Some((Status::Ok, 20)));
}

#[test]
fn complete_pending_future_completes_during_checkpoint_and_grow_index() {
    let dir = TempDir::new("future-cpr-grow");
    let store = FasterKv::<u64, u64>::open(StoreConfig {
        filepath: Some(dir.path().join("log")),
        checkpoint_dir: Some(dir.path().join("ckpt")),
        index_buckets: 1024,
        log: SMALL_LOG,
        ..StoreConfig::default()
    })
    .unwrap();
    let mut s = store.start_session();
    for k in 0..400u64 {
        let mut op = U64Op::new(k, k + 1);
        assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
    }

    // Start CPR checkpoint and drive it to completion via `complete_pending_future`.
    let ckpt_done = Arc::new(AtomicBool::new(false));
    let ckpt_flag = ckpt_done.clone();
    let _token = store
        .checkpoint(
            None,
            Some(Arc::new(move |status, _serial| {
                assert_eq!(status, Status::Ok);
                ckpt_flag.store(true, Ordering::Release);
            })),
        )
        .expect("checkpoint start");
    block_on_counting(s.complete_pending_future(), Duration::from_secs(5));
    assert!(ckpt_done.load(Ordering::Acquire));

    // Start grow_index and drive it via `complete_pending_future` + `complete_pending_wait`.
    let grown = Arc::new(AtomicU64::new(0));
    let grown_cb = grown.clone();
    assert!(store.grow_index(Some(Box::new(move |new_size| {
        grown_cb.store(new_size, Ordering::Release);
    }))));
    block_on_counting(s.complete_pending_future(), Duration::from_secs(5));
    assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
    assert_eq!(grown.load(Ordering::Acquire), 2048);
}

#[test]
fn cold_index_cold_store_and_f2_async_wait_and_future() {
    let dir = TempDir::new("cold-f2-async");

    // 1. ColdIndexSession complete_pending_wait & complete_pending_future
    {
        let ci = ColdIndex::open(
            dir.path().join("ci"),
            ColdIndexConfig {
                index_buckets: 256,
                log: SMALL_LOG,
                ..Default::default()
            },
        )
        .unwrap();
        let mut s = ci.try_start_session().unwrap();
        for i in 0..400u64 {
            let h = i.hash();
            let _ = s.update(h, ColdIndexUpdate::Reserve, i * 2 + 1, |_| {});
            let _ = s.update(
                h,
                ColdIndexUpdate::CompareExchange {
                    expected: ColdIndexEntry::Reserved,
                    address: Address::new(1, (i % 30) * 64 + 64),
                },
                i * 2 + 2,
                |_| {},
            );
            if i % 64 == 0 {
                s.complete_pending_wait(Some(Duration::from_secs(5)));
            }
        }
        block_on_counting(s.complete_pending_future(), Duration::from_secs(5));
        assert!(s.complete_pending_wait(None));
    }

    // 2. ColdStoreSession complete_pending_wait & complete_pending_future
    {
        let cs = ColdStore::<u64, u64>::open(
            dir.path().join("cs"),
            ColdStoreConfig {
                index_buckets: 256,
                index_log: SMALL_LOG,
                data_log: SMALL_LOG,
                ..Default::default()
            },
        )
        .unwrap();
        let mut s = cs.try_start_session().unwrap();
        for k in 0..300u64 {
            let mut op = U64Op::new(k, k * 7);
            let _ = s.upsert(&mut op, k + 1);
            if k % 64 == 0 {
                s.complete_pending_wait(Some(Duration::from_secs(5)));
            }
        }
        assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));

        let mut read_op = U64Op::new(5, 0);
        let out = read_op.out.clone();
        let st = s.read(&mut read_op, 1000);
        if st == Status::Pending {
            block_on_counting(s.complete_pending_future(), Duration::from_secs(5));
            assert_eq!(out.get(), Some((Status::Ok, 35)));
        } else {
            assert_eq!(st, Status::Ok);
            assert_eq!(read_op.value, 35);
        }
    }

    // 3. F2Session complete_pending_wait, complete_pending_future, and concurrent checkpoint
    {
        let mut cfg = F2Config::new(dir.path().join("f2"));
        cfg.hot_index_buckets = 1024;
        cfg.cold_index_buckets = 256;
        cfg.hot_log = SMALL_LOG;
        cfg.cold_log = SMALL_LOG;
        cfg.cold_index_log = SMALL_LOG;
        let f2 = F2Kv::<u64, u64>::open(cfg).unwrap();
        let mut s = f2.start_session();
        for k in 0..1000u64 {
            let mut op = U64Op::new(k, k * 11);
            assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
            if k % 64 == 0 {
                s.refresh();
            }
        }
        s.refresh();
        assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));

        // Compact hot -> cold so key 3 lives in cold tier and requires async I/O.
        let ro = f2.hot_store().safe_read_only_address();
        assert!(ro > f2.hot_store().begin_address());
        let _ = f2.compact_hot(ro, 1).unwrap();

        let mut read_op = U64Op::new(3, 0);
        let out = read_op.out.clone();
        let st = s.read(&mut read_op, 2000);
        if st == Status::Pending {
            block_on_counting(s.complete_pending_future(), Duration::from_secs(5));
            assert_eq!(out.get(), Some((Status::Ok, 33)));
        } else {
            assert_eq!(st, Status::Ok);
            assert_eq!(read_op.value, 33);
        }

        // Concurrent F2 checkpoint driven via `F2Session::complete_pending_future`.
        let ckpt_cb_hit = Arc::new(AtomicBool::new(false));
        let flag = ckpt_cb_hit.clone();
        f2.checkpoint_async(
            false,
            Some(Arc::new(move |status, _serial| {
                assert_eq!(status, Status::Ok);
                flag.store(true, Ordering::Release);
            })),
        )
        .unwrap();
        while !ckpt_cb_hit.load(Ordering::Acquire)
            || f2.checkpoint_phase() != F2CheckpointPhase::Rest
        {
            block_on_counting(s.complete_pending_future(), Duration::from_secs(5));
            s.refresh();
            std::thread::yield_now();
        }
        assert!(ckpt_cb_hit.load(Ordering::Acquire));
        assert_eq!(f2.checkpoint_phase(), F2CheckpointPhase::Rest);
    }
}

#[test]
fn refresh_callback_reentrancy_unwind_and_f2_forwarding() {
    let store = Arc::new(
        FasterKv::<u64, u64>::open(StoreConfig {
            index_buckets: 1024,
            log: SMALL_LOG,
            ..StoreConfig::default()
        })
        .unwrap(),
    );
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_cb = hits.clone();
    let store_cb = store.clone();
    store.set_refresh_callback(Some(Arc::new(move || {
        let prev = hits_cb.fetch_add(1, Ordering::Relaxed);
        if prev == 1 {
            // Re-entrant self-clearing must NOT deadlock.
            store_cb.set_refresh_callback(None);
        }
    })));

    let mut s = store.start_session();
    s.refresh();
    assert_eq!(hits.load(Ordering::Relaxed), 1);
    s.refresh();
    assert_eq!(hits.load(Ordering::Relaxed), 2);
    // Callback cleared itself on second call.
    s.refresh();
    assert_eq!(hits.load(Ordering::Relaxed), 2);

    // Unwind safety: panicking callback leaves session and store usable.
    store.set_refresh_callback(Some(Arc::new(|| panic!("boom in refresh callback"))));
    let panicked = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        s.refresh();
    }));
    assert!(panicked.is_err());
    store.set_refresh_callback(None);
    let mut up = U64Op::new(7, 77);
    assert_eq!(s.upsert(&mut up, 1), Status::Ok);
    let mut rd = U64Op::new(7, 0);
    assert_eq!(s.read(&mut rd, 2), Status::Ok);
    assert_eq!(rd.value, 77);

    // F2Kv::set_refresh_callback forwards to hot_store.
    let dir = TempDir::new("f2-refresh-cb");
    let mut cfg = F2Config::new(dir.path());
    cfg.hot_index_buckets = 1024;
    cfg.cold_index_buckets = 256;
    cfg.hot_log = SMALL_LOG;
    cfg.cold_log = SMALL_LOG;
    cfg.cold_index_log = SMALL_LOG;
    let f2 = F2Kv::<u64, u64>::open(cfg).unwrap();
    let f2_hits = Arc::new(AtomicUsize::new(0));
    let f2_hits_cb = f2_hits.clone();
    f2.set_refresh_callback(Some(Arc::new(move || {
        f2_hits_cb.fetch_add(1, Ordering::Relaxed);
    })));
    let mut f2s = f2.start_session();
    f2s.refresh();
    assert!(f2_hits.load(Ordering::Relaxed) >= 1);
    f2.set_refresh_callback(None);
}

#[cfg(feature = "stats")]
#[test]
fn stats_serde_latency_histogram_and_maintenance_stats() {
    use raster::LatencyHistogram;

    // Empty histogram percentiles return 0.
    let empty = LatencyHistogram::default();
    assert_eq!(empty.count(), 0);
    assert_eq!(empty.p50_us(), 0);
    assert_eq!(empty.p95_us(), 0);
    assert_eq!(empty.p99_us(), 0);

    let dir = TempDir::new("stats-obs");
    let store = FasterKv::<u64, u64>::open(StoreConfig {
        filepath: Some(dir.path().join("log")),
        checkpoint_dir: Some(dir.path().join("ckpt")),
        index_buckets: 1024,
        log: SMALL_LOG,
        ..StoreConfig::default()
    })
    .unwrap();
    store.enable_stats_collection();
    {
        let mut s = store.start_session();
        for k in 0..500u64 {
            let mut op = U64Op::new(k, k);
            assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
            if k % 64 == 0 {
                s.refresh();
            }
        }
        let mut r = U64Op::new(499, 0);
        assert_eq!(s.read(&mut r, 600), Status::Ok);
        let mut m = U64Op::new(499, 5);
        assert_eq!(s.rmw(&mut m, 601), Status::Ok);
        let d = U64Op::new(498, 0);
        assert_eq!(s.delete(&d, 602), Status::Ok);
        // Trigger pending disk read on spilled key 1.
        let mut r2 = U64Op::new(1, 0);
        let _ = s.read(&mut r2, 603);
        assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));

        // Checkpoint + compaction -> MaintenanceStats populated.
        let done = Arc::new(AtomicBool::new(false));
        let flag = done.clone();
        store
            .checkpoint(
                None,
                Some(Arc::new(move |st, _| {
                    assert_eq!(st, Status::Ok);
                    flag.store(true, Ordering::Release);
                })),
            )
            .unwrap();
        assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
        assert!(done.load(Ordering::Acquire));

        let until = store.safe_read_only_address();
        if until > store.begin_address() {
            let _ = s.compact(until, true, 1, false).unwrap();
        }
    }

    let snap = store.stats();
    assert!(snap.latency.count() >= 504);
    assert!(snap.latency.p99_us() >= snap.latency.p50_us());
    assert!(snap.maintenance.checkpoints_started >= 1);
    assert!(snap.maintenance.checkpoints_succeeded >= 1);
    assert_eq!(snap.maintenance.checkpoints_failed, 0);
    assert!(snap.maintenance.compactions_completed >= 1);

    // Serialize via toml to prove serde::Serialize across the entire StoreStats tree.
    let serialized = toml::to_string(&snap).expect("StoreStats must serialize cleanly");
    assert!(serialized.contains("checkpoints_succeeded"));
    assert!(serialized.contains("buckets"));

    store.reset_stats();
    let after = store.stats();
    assert_eq!(after.latency.count(), 0);
    assert_eq!(after.maintenance.checkpoints_started, 0);
    assert_eq!(after.maintenance.compactions_completed, 0);

    // F2Stats maintenance & serde verification.
    let mut cfg = F2Config::new(dir.path().join("f2"));
    cfg.hot_index_buckets = 1024;
    cfg.cold_index_buckets = 256;
    cfg.hot_log = SMALL_LOG;
    cfg.cold_log = SMALL_LOG;
    cfg.cold_index_log = SMALL_LOG;
    let mut f2 = F2Kv::<u64, u64>::open(cfg).unwrap();
    f2.enable_stats_collection();
    {
        let mut s = f2.start_session();
        for k in 0..1000u64 {
            let mut op = U64Op::new(k, k * 2);
            assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
            if k % 64 == 0 {
                s.refresh();
            }
        }
        s.refresh();
        assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
    }
    let ro = f2.hot_store().safe_read_only_address();
    assert!(ro > f2.hot_store().begin_address());
    let _ = f2.compact_hot(ro, 1).unwrap();
    f2.checkpoint().unwrap();

    let f2_snap = f2.stats();
    assert!(f2_snap.maintenance.checkpoints_started >= 1);
    assert!(f2_snap.maintenance.checkpoints_succeeded >= 1);
    assert!(f2_snap.maintenance.compactions_completed >= 1);
    let f2_toml = toml::to_string(&f2_snap).expect("F2Stats must serialize cleanly");
    assert!(f2_toml.contains("checkpoints_succeeded"));

    f2.reset_stats();
    let f2_after = f2.stats();
    assert_eq!(f2_after.maintenance.checkpoints_started, 0);
    assert_eq!(f2_after.maintenance.compactions_completed, 0);
}

#[cfg(feature = "tracing")]
#[test]
fn tracing_feature_emits_cold_path_events_cleanly() {
    let dir = TempDir::new("tracing-events");
    let store = FasterKv::<u64, u64>::open(StoreConfig {
        filepath: Some(dir.path().join("log")),
        checkpoint_dir: Some(dir.path().join("ckpt")),
        index_buckets: 1024,
        log: SMALL_LOG,
        ..StoreConfig::default()
    })
    .unwrap();
    let mut s = store.start_session();
    for k in 0..200u64 {
        let mut op = U64Op::new(k, k);
        assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
    }
    let done = Arc::new(AtomicBool::new(false));
    let flag = done.clone();
    store
        .checkpoint(
            None,
            Some(Arc::new(move |st, _| {
                assert_eq!(st, Status::Ok);
                flag.store(true, Ordering::Release);
            })),
        )
        .unwrap();
    assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
    assert!(done.load(Ordering::Acquire));
    assert!(store.grow_index(None));
    assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
}

#[test]
fn raster_inspect_verifies_valid_and_detects_corrupt_checkpoints() {
    let bin = env!("CARGO_BIN_EXE_raster-inspect");
    let dir = TempDir::new("inspect-cli");

    // 1. Create a FasterKv checkpoint with overflow buckets (small index = 64 buckets, 600 keys).
    let ckpt_root = dir.path().join("store-ckpt");
    let token = {
        let store = FasterKv::<u64, u64>::open(StoreConfig {
            filepath: Some(dir.path().join("store-log")),
            checkpoint_dir: Some(ckpt_root.clone()),
            index_buckets: 64,
            log: SMALL_LOG,
            ..StoreConfig::default()
        })
        .unwrap();
        let mut s = store.start_session();
        for k in 0..600u64 {
            let mut op = U64Op::new(k, k * 3);
            assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
            if k % 64 == 0 {
                s.refresh();
            }
        }
        let done = Arc::new(AtomicBool::new(false));
        let flag = done.clone();
        let tok = store
            .checkpoint(
                None,
                Some(Arc::new(move |st, _| {
                    assert_eq!(st, Status::Ok);
                    flag.store(true, Ordering::Release);
                })),
            )
            .unwrap();
        assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
        assert!(done.load(Ordering::Acquire));
        tok
    };

    // Valid store checkpoint root (API + CLI + --json).
    let report = inspect_path(&ckpt_root).unwrap();
    assert!(report.valid, "expected valid store checkpoint: {report:?}");
    assert_eq!(report.artifacts.len(), 2);

    let out = Command::new(bin)
        .args(["--json", ckpt_root.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "raster-inspect failed: {}",
        String::from_utf8_lossy(&out.stderr)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(stdout.contains("\"valid\":true"), "stdout: {stdout}");

    // Single-file inspection: info.dat (index & log) and ht.dat.
    let idx_dir = ckpt_root.join("index-checkpoints").join(token.to_string());
    let cpr_dir = ckpt_root.join("cpr-checkpoints").join(token.to_string());
    assert_eq!(
        inspect_path(&idx_dir.join("info.dat")).unwrap().artifacts[0].kind,
        ArtifactKind::IndexMetadata
    );
    assert_eq!(
        inspect_path(&idx_dir.join("ht.dat")).unwrap().artifacts[0].kind,
        ArtifactKind::IndexHashTable
    );
    assert_eq!(
        inspect_path(&cpr_dir.join("info.dat")).unwrap().artifacts[0].kind,
        ArtifactKind::LogMetadata
    );

    // 2. Corrupt ofb.dat null slot 0 -> must fail structural check.
    let ofb0 = idx_dir.join("ofb.dat");
    assert!(fs::metadata(&ofb0).unwrap().len() >= 64);
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut f = fs::OpenOptions::new().write(true).open(&ofb0).unwrap();
        f.seek(SeekFrom::Start(0)).unwrap();
        f.write_all(&[0xFF]).unwrap();
    }
    let bad_out = Command::new(bin)
        .args(["--json", idx_dir.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!bad_out.status.success());
    let bad_json = String::from_utf8(bad_out.stdout).unwrap();
    assert!(bad_json.contains("\"valid\":false"));
    assert!(bad_json.contains("ofb.dat"));
    {
        use std::io::{Seek, SeekFrom, Write};
        let mut f = fs::OpenOptions::new().write(true).open(&ofb0).unwrap();
        f.seek(SeekFrom::Start(0)).unwrap();
        f.write_all(&[0x00]).unwrap();
    }

    // 3. Corrupt ht.dat with read-cache bit (bit 47 -> byte 5 bit 0x80) -> must fail structural check.
    let ht = idx_dir.join("ht.dat");
    let orig_ht = fs::read(&ht).unwrap();
    let mut bad_ht = orig_ht.clone();
    bad_ht[0] = 64;
    bad_ht[5] |= 0x80;
    fs::write(&ht, &bad_ht).unwrap();
    assert!(!inspect_path(&idx_dir).unwrap().valid);
    fs::write(&ht, &orig_ht).unwrap();

    // 4. Delete session .dat file -> CPR dir must fail.
    let session_file = fs::read_dir(&cpr_dir)
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.file_name().and_then(|n| n.to_str()) != Some("info.dat"))
        .expect("session .dat file");
    let orig_session = fs::read(&session_file).unwrap();
    assert_eq!(
        inspect_path(&session_file).unwrap().artifacts[0].kind,
        ArtifactKind::SessionRecord
    );
    fs::remove_file(&session_file).unwrap();
    assert!(!inspect_path(&cpr_dir).unwrap().valid);
    fs::write(&session_file, &orig_session).unwrap();
    assert!(inspect_path(&cpr_dir).unwrap().valid);

    // 5. F2Kv root inspection (RASTERF2 + RASTERC2 + all 3 component checkpoints).
    let f2_root = dir.path().join("f2-root");
    {
        let mut cfg = F2Config::new(&f2_root);
        cfg.hot_index_buckets = 1024;
        cfg.cold_index_buckets = 256;
        cfg.hot_log = SMALL_LOG;
        cfg.cold_log = SMALL_LOG;
        cfg.cold_index_log = SMALL_LOG;
        let mut f2 = F2Kv::<u64, u64>::open(cfg).unwrap();
        {
            let mut s = f2.start_session();
            for k in 0..100u64 {
                let mut op = U64Op::new(k, k * 9);
                assert_eq!(s.upsert(&mut op, k + 1), Status::Ok);
            }
            assert!(s.complete_pending_wait(Some(Duration::from_secs(5))));
        }
        f2.checkpoint().unwrap();
    }
    let f2_report = inspect_path(&f2_root).unwrap();
    assert!(f2_report.valid, "expected valid F2 root: {f2_report:?}");
    assert_eq!(f2_report.artifacts[0].kind, ArtifactKind::F2Catalog);

    let f2_cli = Command::new(bin)
        .args(["--json", f2_root.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(f2_cli.status.success());

    // Corrupt `cold-index-token` override -> F2 root inspection must fail!
    let cold_idx_dir = f2_root.join("cold/index-checkpoints");
    let cold_tok_dir = fs::read_dir(&cold_idx_dir)
        .unwrap()
        .flatten()
        .next()
        .unwrap()
        .path();
    let pair_file = cold_tok_dir.join("cold-index-token");
    fs::write(&pair_file, b"corrupt-override").unwrap();
    assert_eq!(
        inspect_path(&pair_file).unwrap().artifacts[0].kind,
        ArtifactKind::ColdIndexToken
    );
    assert!(!inspect_path(&pair_file).unwrap().valid);
    assert!(!inspect_path(&f2_root).unwrap().valid);
    fs::remove_file(&pair_file).unwrap();
    assert!(inspect_path(&f2_root).unwrap().valid);

    // 6. Verify 8-entry C++ ColdIndex `ht.dat` (`cpp-cold-ht`) inspection + reserved-bit rejection.
    {
        let ci_tok_dir = fs::read_dir(f2_root.join("cold/cold-index/index-checkpoints"))
            .unwrap()
            .flatten()
            .next()
            .unwrap()
            .path();
        let ci_ht_path = ci_tok_dir.join("ht.dat");
        let ci_report = inspect_path(&ci_tok_dir).unwrap();
        assert!(ci_report.valid, "expected valid cpp-cold-ht: {ci_report:?}");
        assert!(ci_report.artifacts[0].summary.contains("cpp-cold-ht"));
        let orig_ci_ht = fs::read(&ci_ht_path).unwrap();
        let mut bad_ci_ht = orig_ci_ht.clone();
        // Set reserved bit in ColdLogIndexHashBucketEntry (bits 51..62 -> byte 7 bit 0x20).
        bad_ci_ht[0] = 64;
        bad_ci_ht[7] |= 0x20;
        fs::write(&ci_ht_path, &bad_ci_ht).unwrap();
        assert!(!inspect_path(&ci_tok_dir).unwrap().valid);
        fs::write(&ci_ht_path, &orig_ci_ht).unwrap();
    }

    // 7. Unknown flag exits with code 2 and still emits JSON when --json follows.
    let unknown_flag = Command::new(bin)
        .args(["--bogus-flag", "--json"])
        .output()
        .unwrap();
    assert_eq!(unknown_flag.status.code(), Some(2));
    let unknown_json = String::from_utf8(unknown_flag.stdout).unwrap();
    assert!(unknown_json.contains("\"valid\":false"));

    // 8. JSON escaping on missing path with quotes/backslashes produces valid escaped JSON.
    let weird = dir.path().join("missing-\"quote\"\\slash");
    let err_out = Command::new(bin)
        .args(["--json", weird.to_str().unwrap()])
        .output()
        .unwrap();
    assert!(!err_out.status.success());
    let err_json = String::from_utf8(err_out.stdout).unwrap();
    assert!(err_json.contains("\"valid\":false"));
    assert!(err_json.contains("\\\"quote\\\""));
    assert!(err_json.contains("\\\\slash"));
}
