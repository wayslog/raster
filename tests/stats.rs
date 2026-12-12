#![cfg(feature = "stats")]

use rasterkv::device::{Device, FileDevice, ReadCallback, WriteCallback};
use rasterkv::stats::{
    ColdIndexOpStats, ColdStoreStats, F2Stats, HashIndexOpStats, IoStats, OpStats, PER_REQ_BUCKETS,
    ReadCacheStats, StoreStats,
};
use rasterkv::{
    Address, ColdIndex, ColdIndexConfig, ColdIndexEntry, ColdIndexOutcome, ColdIndexUpdate,
    ColdStore, ColdStoreConfig, DeleteContext, DeleteOptions, F2Kv, FasterKv, Guid, Key,
    KeyContext, LogConfig, ReadCacheConfig, ReadContext, RmwContext, Status, StoreConfig,
    UpsertContext, ValueSlot,
};
use std::cell::Cell;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("raster-stats-{name}-{}", Guid::new()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

struct TempDirGuard(PathBuf);
impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

type StepHook = Arc<Mutex<Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>>>;

const SMALL_LOG: LogConfig = LogConfig {
    page_bits: 12,
    memory_pages: 4,
    mutable_fraction: 0.5,
};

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

// SAFETY: Value is fixed-size `u64` and fully initialized in `put`.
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

// SAFETY: Value is fixed-size `u64` and fully initialized in `rmw_initial`/`rmw_copy`.
unsafe impl RmwContext<u64, u64> for U64Op {
    fn rmw_initial(&mut self, slot: ValueSlot<'_, u64>) {
        slot.write(self.value);
    }

    fn rmw_copy(&mut self, old: &u64, slot: ValueSlot<'_, u64>) {
        slot.write(old + self.value);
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

#[derive(Clone)]
struct AtomicU64Op {
    key: u64,
    value: u64,
    out: Rc<Cell<Option<(Status, u64)>>>,
}

impl AtomicU64Op {
    fn new(key: u64, value: u64) -> Self {
        Self {
            key,
            value,
            out: Rc::default(),
        }
    }
}

// SAFETY: Fixed-size integer key owned by the context.
unsafe impl KeyContext<u64> for AtomicU64Op {
    fn key(&self) -> &u64 {
        &self.key
    }
}

impl ReadContext<u64, AtomicU64> for AtomicU64Op {
    fn get(&mut self, value: &AtomicU64) {
        self.value = value.load(Ordering::Relaxed);
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: Fixed-size AtomicU64 initialized completely.
unsafe impl UpsertContext<u64, AtomicU64> for AtomicU64Op {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }

    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.value, Ordering::Relaxed);
        true
    }
}

// SAFETY: Fixed-size AtomicU64 initialized completely.
unsafe impl RmwContext<u64, AtomicU64> for AtomicU64Op {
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

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: Fixed-size AtomicU64 tombstone layout.
unsafe impl DeleteContext<u64> for AtomicU64Op {}

fn assert_op_invariants(op: &OpStats, check_invalidations: bool) {
    assert_eq!(op.total, op.sync + op.pending);
    let iop_sum: u64 = op.per_req_iops.iter().sum();
    assert_eq!(iop_sum, op.total, "per_req_iops sum mismatch: {op:?}");
    if check_invalidations {
        let inv_sum: u64 = op.per_req_record_invalidations.iter().sum();
        assert_eq!(
            inv_sum, op.total,
            "per_req_record_invalidations sum mismatch: {op:?}"
        );
    }
    let min_iops: u64 = op
        .per_req_iops
        .iter()
        .enumerate()
        .map(|(bucket, &count)| bucket as u64 * count)
        .sum();
    assert!(op.iops >= min_iops);
}

fn find_same_bucket_tag_keys(count: usize, index_buckets: u64) -> Vec<u64> {
    let target_bucket = 0u64.hash() & (index_buckets - 1);
    let target_tag = 0u64.hash() >> 48;
    let mut keys = vec![0u64];
    for candidate in 1u64.. {
        let h = candidate.hash();
        if (h & (index_buckets - 1)) == target_bucket && (h >> 48) == target_tag {
            keys.push(candidate);
            if keys.len() == count {
                return keys;
            }
        }
    }
    unreachable!()
}

#[test]
fn sync_and_pending_ops_and_multi_hop_iops() {
    let dir = temp_dir("sync-pending-iops");
    let _guard = TempDirGuard(dir.clone());
    let device = Arc::new(FileDevice::open(dir.join("log"), 16, 2).unwrap());
    let store = FasterKv::<u64, u64>::with_device(
        StoreConfig {
            index_buckets: 1,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        device,
    );

    let chain_keys = find_same_bucket_tag_keys(3, 1);
    let mut session = store.start_session();

    // Sync upserts for the 3 colliding keys.
    for (i, &k) in chain_keys.iter().enumerate() {
        assert_eq!(
            session.upsert(&mut U64Op::new(k, 100 + i as u64), i as u64 + 1),
            Status::Ok
        );
    }

    // Sync read hit + sync read miss.
    let mut hit = U64Op::new(chain_keys[0], 0);
    assert_eq!(session.read(&mut hit, 10), Status::Ok);
    assert_eq!(hit.value, 100);
    let mut miss = U64Op::new(999_999, 0);
    assert_eq!(session.read(&mut miss, 11), Status::NotFound);

    // Sync RMW (initial + copy) and sync delete (miss + hit).
    assert_eq!(session.rmw(&mut U64Op::new(777, 10), 12), Status::Ok);
    assert_eq!(session.rmw(&mut U64Op::new(777, 5), 13), Status::Ok);
    assert_eq!(session.delete(&U64Op::new(888, 0), 14), Status::NotFound);
    assert_eq!(session.delete(&U64Op::new(777, 0), 15), Status::Ok);

    let s1 = store.stats();
    assert_eq!(s1.reads.total, 2);
    assert_eq!(s1.reads.sync, 2);
    assert_eq!(s1.reads.pending, 0);
    assert_eq!(s1.reads.per_req_iops[0], 2);
    assert_eq!(s1.upserts.total, 3);
    assert_eq!(s1.upserts.sync, 3);
    assert_eq!(s1.rmws.total, 2);
    assert_eq!(s1.rmws.sync, 2);
    assert_eq!(s1.deletes.total, 2);
    assert_eq!(s1.deletes.sync, 2);
    assert_op_invariants(&s1.reads, false);
    assert_op_invariants(&s1.upserts, true);
    assert_op_invariants(&s1.rmws, true);
    assert_op_invariants(&s1.deletes, true);

    // Evict the 3 colliding keys to disk by filling the 4-page log.
    for filler in 1..=1000u64 {
        let key = filler * 10_000 + 1;
        if !chain_keys.contains(&key) {
            assert_eq!(
                session.upsert(&mut U64Op::new(key, filler), 100 + filler),
                Status::Ok
            );
        }
    }
    session.refresh();
    assert!(store.head_address() > Address::new(0, 64));

    // Read chain_keys[2] (head -> 1 hop), chain_keys[1] (2 hops), chain_keys[0] (3 hops).
    for (expected_hops, &k) in [
        (1usize, &chain_keys[2]),
        (2, &chain_keys[1]),
        (3, &chain_keys[0]),
    ] {
        let mut op = U64Op::new(k, 0);
        let out = op.out.clone();
        assert_eq!(
            session.read(&mut op, 1000 + expected_hops as u64),
            Status::Pending
        );
        assert!(session.complete_pending(true));
        assert_eq!(out.get().unwrap().0, Status::Ok);
    }

    // Pending RMW on disk record (chain_keys[2], 1 hop).
    let mut rmw_op = U64Op::new(chain_keys[2], 10);
    let rmw_out = rmw_op.out.clone();
    assert_eq!(session.rmw(&mut rmw_op, 2000), Status::Pending);
    assert!(session.complete_pending(true));
    assert_eq!(rmw_out.get().unwrap().0, Status::Ok);

    let s2 = store.stats();
    assert_eq!(s2.reads.pending, 3);
    assert_eq!(s2.reads.iops, 1 + 2 + 3);
    assert_eq!(s2.reads.per_req_iops[1], 1);
    assert_eq!(s2.reads.per_req_iops[2], 1);
    assert_eq!(s2.reads.per_req_iops[3], 1);
    assert_op_invariants(&s2.reads, false);
    assert_eq!(s2.rmws.pending, 1);
    assert_eq!(s2.rmws.per_req_iops[1], 1);
    assert_op_invariants(&s2.rmws, true);
}

#[test]
fn cas_contention_tracks_record_invalidations() {
    #[derive(Clone)]
    struct ContendUpsert {
        key: u64,
        value: u64,
        step: StepHook,
    }

    // SAFETY: Fixed-size key owned by context.
    unsafe impl KeyContext<u64> for ContendUpsert {
        fn key(&self) -> &u64 {
            &self.key
        }
    }

    // SAFETY: Fixed-size value initialized completely; declines atomic put so CAS runs.
    unsafe impl UpsertContext<u64, u64> for ContendUpsert {
        fn put(&mut self, slot: ValueSlot<'_, u64>) {
            if let Some((ready_tx, go_rx)) = self.step.lock().unwrap().take() {
                ready_tx.send(()).unwrap();
                go_rx.recv().unwrap();
            }
            slot.write(self.value);
        }

        fn put_atomic(&mut self, _: &u64) -> bool {
            false
        }
    }

    let store = Arc::new(FasterKv::<u64, u64>::new(StoreConfig {
        index_buckets: 64,
        log: SMALL_LOG,
        ..StoreConfig::default()
    }));
    let (ready_tx, ready_rx) = std::sync::mpsc::channel();
    let (go_tx, go_rx) = std::sync::mpsc::channel();

    let s_other = store.clone();
    let handle = std::thread::spawn(move || {
        let mut session = s_other.start_session();
        let mut op = ContendUpsert {
            key: 42,
            value: 1,
            step: Arc::new(Mutex::new(Some((ready_tx, go_rx)))),
        };
        assert_eq!(session.upsert(&mut op, 1), Status::Ok);
    });

    ready_rx.recv().unwrap();
    {
        let mut session = store.start_session();
        let mut op = ContendUpsert {
            key: 42,
            value: 2,
            step: Arc::new(Mutex::new(None)),
        };
        assert_eq!(session.upsert(&mut op, 1), Status::Ok);
    }
    go_tx.send(()).unwrap();
    handle.join().unwrap();

    let stats = store.stats();
    assert_eq!(stats.upserts.total, 2);
    assert_eq!(stats.upserts.sync, 2);
    assert_eq!(stats.upserts.per_req_record_invalidations[0], 1);
    assert_eq!(stats.upserts.per_req_record_invalidations[1], 1);
    assert_op_invariants(&stats.upserts, true);
}

#[test]
fn conditional_inserts_sync_and_pending_copied_vs_aborted() {
    let dir = temp_dir("conditional-inserts");
    let _guard = TempDirGuard(dir.clone());
    let device = Arc::new(FileDevice::open(dir.join("log"), 16, 2).unwrap());
    let store = FasterKv::<u64, u64>::with_device(
        StoreConfig {
            index_buckets: 1,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        device,
    );
    let keys = find_same_bucket_tag_keys(2, 1);
    let mut session = store.start_session();

    // Insert key[0], then overwrite it so the older record is aborted on sync compact.
    assert_eq!(session.upsert(&mut U64Op::new(keys[0], 1), 1), Status::Ok);
    assert_eq!(session.upsert(&mut U64Op::new(keys[0], 2), 2), Status::Ok);
    // Insert a live key[1] in the same bucket/tag above key[0].
    assert_eq!(session.upsert(&mut U64Op::new(keys[1], 3), 3), Status::Ok);
    // Fill to push page 0 (containing old key[0] and live key[0], key[1]) to safe_read_only.
    for filler in 1..=1000u64 {
        assert_eq!(
            session.upsert(&mut U64Op::new(10_000 + filler, filler), 10 + filler),
            Status::Ok
        );
    }
    session.refresh();
    let until = store.safe_read_only_address();
    assert!(until > store.begin_address());
    let _ = session.compact(until, false, 1, false).unwrap();

    let s1 = store.stats();
    assert!(s1.conditional_inserts.op.total > 0);
    assert!(s1.conditional_inserts.copied > 0);
    assert!(s1.conditional_inserts.op.total > s1.conditional_inserts.copied);
    assert_op_invariants(&s1.conditional_inserts.op, true);

    // Now test a pending conditional insert: keys[0] has an on-disk record at page 0,
    // followed by keys[1] flushed to disk above it, so compacting page 0 must read
    // keys[1] from disk to verify keys[0] has no newer duplicate on disk!
    let dir2 = temp_dir("conditional-inserts-pending");
    let _guard2 = TempDirGuard(dir2.clone());
    let device2 = Arc::new(FileDevice::open(dir2.join("log"), 16, 2).unwrap());
    let store2 = FasterKv::<u64, u64>::with_device(
        StoreConfig {
            index_buckets: 1,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        device2,
    );
    let mut s = store2.start_session();
    // Put keys[0] on page 0.
    assert_eq!(s.upsert(&mut U64Op::new(keys[0], 10), 1), Status::Ok);
    // Advance past page 0 into page 1.
    for filler in 1..=200u64 {
        assert_eq!(
            s.upsert(&mut U64Op::new(100_000 + filler, filler), 10 + filler),
            Status::Ok
        );
    }
    // Put keys[1] on page 1 (same bucket/tag, above keys[0]).
    assert_eq!(s.upsert(&mut U64Op::new(keys[1], 20), 500), Status::Ok);
    // Push both page 0 and page 1 to disk (below head).
    for filler in 201..=900u64 {
        assert_eq!(
            s.upsert(&mut U64Op::new(100_000 + filler, filler), 500 + filler),
            Status::Ok
        );
    }
    assert!(store2.head_address() >= Address::new(2, 0));
    // Compact only page 0 `[begin, Address::new(1, 0))`: checking keys[0] must read
    // keys[1] from page 1 on disk -> PendingCopy!
    let _ = s.compact(Address::new(1, 0), false, 1, false).unwrap();

    let s2 = store2.stats();
    assert!(s2.conditional_inserts.op.pending >= 1);
    assert!(s2.conditional_inserts.op.iops >= 1);
    assert!(s2.conditional_inserts.copied >= 1);
    assert_op_invariants(&s2.conditional_inserts.op, true);
}

#[test]
fn mid_flight_toggle_and_reset_stats() {
    let dir = temp_dir("toggle-reset");
    let _guard = TempDirGuard(dir.clone());
    let device = Arc::new(FileDevice::open(dir.join("log"), 16, 2).unwrap());
    let store = FasterKv::<u64, u64>::with_device(
        StoreConfig {
            index_buckets: 64,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        device,
    );
    assert!(store.stats_collection_enabled());

    let mut session = store.start_session();
    assert_eq!(session.upsert(&mut U64Op::new(1, 10), 1), Status::Ok);
    assert_eq!(session.upsert(&mut U64Op::new(2, 20), 2), Status::Ok);
    for filler in 10..=1000u64 {
        assert_eq!(
            session.upsert(&mut U64Op::new(filler, filler), filler),
            Status::Ok
        );
    }
    session.refresh();
    store.reset_stats();

    // Start pending read for key 1 while enabled, then disable mid-flight before completion.
    let mut op1 = U64Op::new(1, 0);
    let out1 = op1.out.clone();
    assert_eq!(session.read(&mut op1, 1000), Status::Pending);
    store.disable_stats_collection();
    assert!(!store.stats_collection_enabled());
    assert!(session.complete_pending(true));
    assert_eq!(out1.get(), Some((Status::Ok, 10)));

    let s1 = store.stats();
    assert_eq!(s1.reads.total, 1);
    assert_eq!(s1.reads.pending, 1);
    assert_eq!(s1.reads.per_req_iops[1], 1);
    assert_op_invariants(&s1.reads, false);

    // Start pending read for key 2 while disabled, then re-enable mid-flight before completion.
    let mut miss = U64Op::new(999_999, 0);
    assert_eq!(session.read(&mut miss, 1001), Status::NotFound);
    let mut op2 = U64Op::new(2, 0);
    let out2 = op2.out.clone();
    assert_eq!(session.read(&mut op2, 1002), Status::Pending);
    store.enable_stats_collection();
    assert!(store.stats_collection_enabled());
    assert!(session.complete_pending(true));
    assert_eq!(out2.get(), Some((Status::Ok, 20)));

    let s2 = store.stats();
    assert_eq!(s2.reads.total, 1, "disabled ops must not be recorded");
    assert_eq!(s2.reads.pending, 1);

    // Reset clears everything.
    store.reset_stats();
    let cleared = store.stats();
    assert_eq!(cleared.reads, OpStats::default());
    assert_eq!(cleared.upserts, OpStats::default());
    assert_eq!(cleared.rmws, OpStats::default());
    assert_eq!(cleared.deletes, OpStats::default());
    assert_eq!(cleared.conditional_inserts.op, OpStats::default());
    assert_eq!(cleared.conditional_inserts.copied, 0);
    assert_eq!(cleared.refresh_time_ns, 0);
    assert_eq!(cleared.special_phases_time_ns, 0);
    assert_eq!(cleared.throttling_time_ns, 0);
}

#[test]
fn timers_refresh_special_phases_and_throttling() {
    let dir = temp_dir("timers");
    let _guard = TempDirGuard(dir.clone());
    let device = Arc::new(FileDevice::open(dir.join("log"), 16, 2).unwrap());
    let store = FasterKv::<u64, u64>::with_device(
        StoreConfig {
            index_buckets: 64,
            checkpoint_dir: Some(dir.join("checkpoints")),
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        device,
    );

    let mut session = store.start_session();
    assert_eq!(session.upsert(&mut U64Op::new(1, 42), 1), Status::Ok);
    for _ in 0..256 {
        session.refresh();
    }
    assert!(store.stats().refresh_time_ns > 0);

    // Checkpoint drives handle_special_phases during complete_pending.
    let _token = store.checkpoint(None, None).unwrap();
    assert!(session.complete_pending(true));
    let after_ckpt = store.stats();
    assert!(after_ckpt.special_phases_time_ns > 0);
    assert!(after_ckpt.refresh_time_ns >= after_ckpt.special_phases_time_ns);
    drop(session);

    // Slow custom Device with max_pending_ios = 1 to trigger throttling_time_ns.
    struct SlowReadDevice {
        data: Mutex<Vec<u8>>,
    }
    impl Device for SlowReadDevice {
        unsafe fn write_async(&self, offset: u64, src: *const u8, len: usize, done: WriteCallback) {
            let mut buf = self.data.lock().unwrap();
            let end = offset as usize + len;
            if buf.len() < end {
                buf.resize(end, 0);
            }
            // SAFETY: caller ensures `src` is valid for `len` bytes.
            let slice = unsafe { std::slice::from_raw_parts(src, len) };
            buf[offset as usize..end].copy_from_slice(slice);
            done(Ok(()));
        }

        fn read_async(&self, offset: u64, len: usize, done: ReadCallback) {
            let slice = {
                let buf = self.data.lock().unwrap();
                buf[offset as usize..offset as usize + len].to_vec()
            };
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(5));
                done(Ok(slice));
            });
        }
    }

    let slow_store = FasterKv::<u64, u64>::with_device(
        StoreConfig {
            index_buckets: 64,
            device: rasterkv::DeviceOptions {
                max_pending_ios: 1,
                ..Default::default()
            },
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        Arc::new(SlowReadDevice {
            data: Mutex::new(Vec::new()),
        }),
    );
    let mut s = slow_store.start_session();
    for k in 0..1000u64 {
        assert_eq!(s.upsert(&mut U64Op::new(k, k), k + 1), Status::Ok);
    }
    s.refresh();
    let mut op1 = U64Op::new(0, 0);
    let mut op2 = U64Op::new(1, 0);
    assert_eq!(s.read(&mut op1, 1700), Status::Pending);
    assert_eq!(s.read(&mut op2, 1701), Status::Pending);
    assert!(s.complete_pending(true));
    assert!(slow_store.stats().throttling_time_ns > 0);
}

#[test]
fn hash_index_op_stats_tracks_lookups_and_updates() {
    let store = FasterKv::<u64, u64>::new(StoreConfig {
        index_buckets: 64,
        log: SMALL_LOG,
        ..StoreConfig::default()
    });
    let mut session = store.start_session();
    assert_eq!(session.read(&mut U64Op::new(1, 0), 1), Status::NotFound);
    assert_eq!(session.upsert(&mut U64Op::new(1, 10), 2), Status::Ok);
    assert_eq!(session.read(&mut U64Op::new(1, 0), 3), Status::Ok);
    assert_eq!(session.delete(&U64Op::new(1, 0), 4), Status::Ok);

    let hi: HashIndexOpStats = store.hash_index_op_stats();
    assert!(hi.find_entry_calls >= 2);
    assert!(hi.find_entry_success_count >= 1);
    assert!(hi.find_or_create_entry_calls >= 1);
    assert!(hi.try_update_entry_calls >= 1);
    assert!(hi.try_update_entry_success_count >= 1);
}

#[test]
fn read_cache_stats_tracks_hits_misses_copy_to_tail_and_evictions() {
    let dir = temp_dir("read-cache");
    let _guard = TempDirGuard(dir.clone());
    let device = Arc::new(FileDevice::open(dir.join("log"), 16, 2).unwrap());
    let store = FasterKv::<u64, AtomicU64>::with_read_cache(
        StoreConfig {
            index_buckets: 64,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        device,
        ReadCacheConfig {
            pre_allocate: true,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.25,
            },
        },
    );
    let mut session = store.start_session();
    for k in 0..2000u64 {
        assert_eq!(
            session.upsert(&mut AtomicU64Op::new(k, k + 1), k + 1),
            Status::Ok
        );
    }
    session.refresh();

    // Read cold key 0 -> miss in RC, disk read inserts into RC.
    let mut op = AtomicU64Op::new(0, 0);
    let out = op.out.clone();
    assert_eq!(session.read(&mut op, 2700), Status::Pending);
    assert!(session.complete_pending(true));
    assert_eq!(out.get(), Some((Status::Ok, 1)));

    // Read key 0 again -> RC hit!
    let mut hit = AtomicU64Op::new(0, 0);
    assert_eq!(session.read(&mut hit, 2701), Status::Ok);
    assert_eq!(hit.value, 1);

    // Invalidate key 0 in RC, then fill RC with >4 pages of cold reads to force
    // evictions (both valid and invalidated) and populate the RC read-only window.
    assert_eq!(
        session.upsert(&mut AtomicU64Op::new(0, 99), 2702),
        Status::Ok
    );
    for k in 1..800u64 {
        let mut r = AtomicU64Op::new(k, 0);
        if session.read(&mut r, 2800 + k) == Status::Pending {
            assert!(session.complete_pending(true));
        }
    }
    // Re-read keys spanning the read-cache read-only region to trigger copy-to-tail.
    for (idx, k) in (350..650u64).step_by(10).enumerate() {
        let mut r_tail = AtomicU64Op::new(k, 0);
        if session.read(&mut r_tail, 4000 + idx as u64) == Status::Pending {
            assert!(session.complete_pending(true));
        }
    }

    let rc: ReadCacheStats = store.read_cache_stats().unwrap();
    assert!(rc.read_calls >= 1);
    assert!(rc.read_success_count >= 1);
    assert!(rc.read_copy_to_tail_calls >= 1);
    assert!(rc.read_copy_to_tail_success_count >= 1);
    assert!(rc.try_insert_calls >= 1);
    assert!(rc.try_insert_success_count >= 1);
    assert!(rc.evicted_records_count >= 1);
    assert!(rc.evicted_records_invalid >= 1);
}

#[test]
fn io_stats_tracks_file_device_buffered_and_direct() {
    for direct in [false, true] {
        let dir = temp_dir(if direct { "io-direct" } else { "io-buffered" });
        let _guard = TempDirGuard(dir.clone());
        let Ok(device) = FileDevice::open_with(dir.join("log"), 16, 2, direct) else {
            // Direct I/O may be unsupported on some tmpfs/macOS mounts.
            continue;
        };
        let store = FasterKv::<u64, u64>::with_device(
            StoreConfig {
                index_buckets: 64,
                log: SMALL_LOG,
                ..StoreConfig::default()
            },
            Arc::new(device),
        );
        let mut session = store.start_session();
        for k in 0..1000u64 {
            assert_eq!(session.upsert(&mut U64Op::new(k, k), k + 1), Status::Ok);
        }
        session.refresh();
        store.wait_for_flushes().unwrap();

        // Disable stats collection: IoStats must still count I/O!
        store.disable_stats_collection();
        let mut op = U64Op::new(0, 0);
        let out = op.out.clone();
        assert_eq!(session.read(&mut op, 1700), Status::Pending);
        assert!(session.complete_pending(true));
        assert_eq!(out.get(), Some((Status::Ok, 0)));

        let io: IoStats = store.io_stats().unwrap();
        assert!(io.write_count >= 1);
        assert!(io.bytes_written >= 4096);
        assert!(io.read_count >= 1);
        assert!(io.bytes_read > 0);
        assert!(store.stats().to_string().contains("IO STATISTICS"));

        store.reset_stats();
        assert_eq!(store.io_stats().unwrap(), IoStats::default());
    }
}

#[cfg(all(target_os = "linux", feature = "io_uring", not(miri)))]
#[test]
fn io_stats_tracks_io_uring_device() {
    use rasterkv::IoUringDevice;

    let probe_dir = temp_dir("io-uring-probe");
    let _probe_guard = TempDirGuard(probe_dir.clone());
    let probe = IoUringDevice::open_with(&probe_dir, 12, false);
    if let Err(err) = probe {
        if matches!(err.raw_os_error(), Some(1 | 13 | 38)) {
            return;
        }
        panic!("unexpected io_uring probe error: {err}");
    }
    drop(probe);

    for direct in [false, true] {
        let dir = temp_dir(if direct {
            "io-uring-direct"
        } else {
            "io-uring-buffered"
        });
        let _guard = TempDirGuard(dir.clone());
        if direct {
            use std::os::unix::fs::OpenOptionsExt;
            #[cfg(target_arch = "aarch64")]
            const O_DIRECT: i32 = 0o200000;
            #[cfg(not(target_arch = "aarch64"))]
            const O_DIRECT: i32 = 0o40000;
            std::fs::create_dir_all(&dir).unwrap();
            let probe_file = dir.join("odirect.probe");
            let ok = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .custom_flags(O_DIRECT)
                .open(&probe_file)
                .is_ok();
            let _ = std::fs::remove_file(&probe_file);
            if !ok {
                continue;
            }
        }
        let device = IoUringDevice::open_with(dir.join("log"), 16, direct).unwrap();
        let store = FasterKv::<u64, u64>::with_device(
            StoreConfig {
                index_buckets: 64,
                log: SMALL_LOG,
                ..StoreConfig::default()
            },
            Arc::new(device),
        );
        let mut session = store.start_session();
        for k in 0..1000u64 {
            assert_eq!(session.upsert(&mut U64Op::new(k, k), k + 1), Status::Ok);
        }
        session.refresh();
        store.wait_for_flushes().unwrap();
        let mut op = U64Op::new(0, 0);
        let out = op.out.clone();
        assert_eq!(session.read(&mut op, 1100), Status::Pending);
        assert!(session.complete_pending(true));
        assert_eq!(out.get(), Some((Status::Ok, 0)));

        let io = store.io_stats().unwrap();
        assert!(io.write_count >= 1);
        assert!(io.bytes_written >= 4096);
        assert!(io.read_count >= 1);
        if direct {
            assert!(io.bytes_read >= rasterkv::device::SECTOR);
        } else {
            assert!(io.bytes_read > 0);
        }

        store.reset_stats();
        assert_eq!(store.io_stats().unwrap(), IoStats::default());
    }
}

#[test]
fn cold_index_op_stats_tracks_all_operations() {
    let dir = temp_dir("cold-index");
    let _guard = TempDirGuard(dir.clone());
    let index = ColdIndex::open(
        dir.join("ci"),
        ColdIndexConfig {
            index_buckets: 256,
            log: SMALL_LOG,
            ..Default::default()
        },
    )
    .unwrap();
    assert!(index.stats_collection_enabled());

    let mut session = index.try_start_session().unwrap();
    // Lookup Empty -> find_entry_calls = 1, find_entry_success_count = 0.
    assert_eq!(
        session.lookup(0u64.hash(), 1, |_| {}),
        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Empty))
    );
    // Reserve -> find_or_create_entry_calls = 1.
    assert_eq!(
        session.update(0u64.hash(), ColdIndexUpdate::Reserve, 2, |_| {}),
        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Reserved))
    );
    // CAS Reserved -> Published -> try_update_entry_calls = 1, success = 1.
    let addr = Address::new(0, 64);
    assert_eq!(
        session.update(
            0u64.hash(),
            ColdIndexUpdate::CompareExchange {
                expected: ColdIndexEntry::Reserved,
                address: addr,
            },
            3,
            |_| {}
        ),
        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(addr)))
    );
    // CAS conflict -> try_update_entry_calls = 2, success = 1.
    assert_eq!(
        session.update(
            0u64.hash(),
            ColdIndexUpdate::CompareExchange {
                expected: ColdIndexEntry::Empty,
                address: Address::new(0, 128),
            },
            4,
            |_| {}
        ),
        Ok(ColdIndexOutcome::Conflict(ColdIndexEntry::Published(addr)))
    );
    // Set -> update_entry_calls = 1.
    let addr2 = Address::new(0, 256);
    assert_eq!(
        session.update(0u64.hash(), ColdIndexUpdate::Set(addr2), 5, |_| {}),
        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(addr2)))
    );
    // Lookup Published -> find_entry_calls = 2, find_entry_success_count = 1.
    assert_eq!(
        session.lookup(0u64.hash(), 6, |_| {}),
        Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(addr2)))
    );

    // Fill chunks to trigger async pending lookup on evicted chunk!
    let tag = (0u64.hash() ^ (1 << 48)) & (7 << 48);
    for b in 0..128u64 {
        let _ = session.update(
            tag | b,
            ColdIndexUpdate::Set(Address::new(0, 64)),
            10 + b,
            |_| {},
        );
    }
    let done = Rc::new(Cell::new(None));
    let done_cb = done.clone();
    assert_eq!(
        session.lookup(0u64.hash(), 200, move |res| done_cb.set(Some(res))),
        Err(Status::Pending)
    );
    assert!(session.complete_pending(true));
    assert_eq!(
        done.get(),
        Some(Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Published(
            addr2
        ))))
    );

    let s: ColdIndexOpStats = index.stats();
    assert_eq!(s.find_entry_calls, 3);
    assert_eq!(s.find_entry_success_count, 2);
    assert_eq!(s.find_or_create_entry_calls, 1);
    assert_eq!(s.try_update_entry_calls, 2);
    assert_eq!(s.try_update_entry_success_count, 1);
    assert_eq!(s.update_entry_calls, 129);
    assert!(s.store.reads.pending >= 1);

    let mut formatted = String::new();
    let mut buf = Vec::new();
    index.write_stats(&mut buf).unwrap();
    formatted.push_str(std::str::from_utf8(&buf).unwrap());
    assert!(formatted.contains("==== COLD-INDEX ===="));

    index.disable_stats_collection();
    assert!(!index.stats_collection_enabled());
    let published = |address| ColdIndexOutcome::Entry(ColdIndexEntry::Published(address));
    let replace = ColdIndexUpdate::CompareExchange {
        expected: ColdIndexEntry::Published(addr2),
        address: addr,
    };
    let callback = done.clone();
    done.set(None);
    assert_eq!(
        session.update(0u64.hash(), replace, 201, move |result| {
            callback.set(Some(result));
        }),
        Err(Status::Pending)
    );
    index.enable_stats_collection();
    assert!(session.complete_pending(true));
    assert_eq!(done.take(), Some(Ok(published(addr))));
    let resumed = index.stats();
    assert_eq!(resumed.try_update_entry_calls, s.try_update_entry_calls);
    assert_eq!(
        resumed.try_update_entry_success_count,
        s.try_update_entry_success_count
    );
    assert_eq!(resumed.store.rmws, s.store.rmws);

    index.disable_stats_collection();
    assert_eq!(
        session.lookup(0u64.hash(), 202, |_| {}),
        Ok(published(addr))
    );
    assert_eq!(
        session.update(0u64.hash(), ColdIndexUpdate::Set(addr2), 203, |_| {}),
        Ok(published(addr2))
    );
    let muted = index.stats();
    assert_eq!(muted.find_entry_calls, s.find_entry_calls);
    assert_eq!(muted.find_entry_success_count, s.find_entry_success_count);
    assert_eq!(muted.update_entry_calls, s.update_entry_calls);
    index.enable_stats_collection();
    assert_eq!(
        session.update(0u64.hash(), replace, 204, |_| {}),
        Ok(published(addr))
    );
    let resumed = index.stats();
    assert_eq!(resumed.try_update_entry_calls, s.try_update_entry_calls + 1);
    assert_eq!(
        resumed.try_update_entry_success_count,
        s.try_update_entry_success_count + 1
    );
    index.reset_stats();
    assert_eq!(index.stats().find_entry_calls, 0);
}

#[test]
fn cold_store_stats_separates_logical_ops_from_subreads_and_omits_data_hash_index() {
    let dir = temp_dir("cold-store");
    let _guard = TempDirGuard(dir.clone());
    let cold_arc = Arc::new(
        ColdStore::<u64, u64>::open(
            dir.join("cs"),
            ColdStoreConfig {
                index_buckets: 64,
                index_log: SMALL_LOG,
                data_log: SMALL_LOG,
                ..Default::default()
            },
        )
        .unwrap(),
    );
    let mut session = cold_arc.start_session();

    // 1 upsert + 1 read + 1 RMW (on existing) + 1 non-forced delete + 1 conditional_insert ok + 1 aborted.
    assert_eq!(session.upsert(&mut U64Op::new(1, 10), 1), Status::Ok);

    // Evict key 1 to disk so RMW and Delete must issue cold data sub-reads!
    for k in 2..=1000u64 {
        let mut op = U64Op::new(k, k);
        if session.upsert(&mut op, k) == Status::Pending {
            assert!(session.complete_pending(true));
        }
    }
    session.refresh();

    // Explicit cold read (pending).
    let mut r1 = U64Op::new(1, 0);
    let r1_out = r1.out.clone();
    assert_eq!(session.read(&mut r1, 1700), Status::Pending);
    assert!(session.complete_pending(true));
    assert_eq!(r1_out.get(), Some((Status::Ok, 10)));

    // Pending cold RMW on key 1 (sub-read must NOT count toward data.reads!).
    let mut rmw1 = U64Op::new(1, 5);
    let rmw1_out = rmw1.out.clone();
    assert_eq!(session.rmw(&mut rmw1, 1701), Status::Pending);
    assert!(session.complete_pending(true));
    assert_eq!(rmw1_out.get().unwrap().0, Status::Ok);

    // Evict key 1's updated record, then pending cold delete (presence sub-read must NOT count toward data.reads!).
    for k in 1001..=2000u64 {
        let mut op = U64Op::new(k, k);
        if session.upsert(&mut op, 1701 + k) == Status::Pending {
            assert!(session.complete_pending(true));
        }
    }
    session.refresh();
    let del_op = U64Op::new(1, 0);
    let del_out = del_op.out.clone();
    assert_eq!(
        session.delete(
            &del_op,
            2000,
            DeleteOptions {
                force_tombstone: false
            }
        ),
        Status::Pending
    );
    assert!(session.complete_pending(true));
    assert_eq!(del_out.get().unwrap().0, Status::Ok);

    // Conditional insert: find an empty ColdIndex slot, do 1 Ok (copied) + 1 Aborted.
    let ci_key = (99_001u64..)
        .find(|k| {
            let res = session.lookup_head(k.hash(), 2000, |_| {});
            if res == Err(Status::Pending) {
                assert!(session.complete_pending(true));
                false
            } else {
                res == Ok(ColdIndexOutcome::Entry(ColdIndexEntry::Empty))
            }
        })
        .unwrap();
    let mut ci_ok = U64Op::new(ci_key, 123);
    let ci_ok_out = ci_ok.out.clone();
    let ci_ok_status = match session.conditional_insert(&mut ci_ok, ColdIndexEntry::Empty, 2001) {
        Status::Pending => {
            assert!(session.complete_pending(true));
            ci_ok_out.get().unwrap().0
        }
        status => status,
    };
    assert_eq!(ci_ok_status, Status::Ok);

    let mut ci_abort = U64Op::new(ci_key, 456);
    let ci_abort_out = ci_abort.out.clone();
    let ci_abort_status =
        match session.conditional_insert(&mut ci_abort, ColdIndexEntry::Empty, 2002) {
            Status::Pending => {
                assert!(session.complete_pending(true));
                ci_abort_out.get().unwrap().0
            }
            status => status,
        };
    assert_eq!(ci_abort_status, Status::Aborted);

    // ColdStore CAS conflict after read_only advances past the appended record still counts invalidation.
    let (r_tx, r_rx) = std::sync::mpsc::channel();
    let (g_tx, g_rx) = std::sync::mpsc::channel();
    #[derive(Clone)]
    struct SlowColdUpsert {
        key: u64,
        val: u64,
        out: Rc<Cell<Option<Status>>>,
        hook: StepHook,
    }
    // SAFETY: Fixed-size key.
    unsafe impl KeyContext<u64> for SlowColdUpsert {
        fn key(&self) -> &u64 {
            &self.key
        }
    }
    // SAFETY: Fixed-size value initialized completely.
    unsafe impl UpsertContext<u64, u64> for SlowColdUpsert {
        fn put(&mut self, slot: ValueSlot<'_, u64>) {
            if let Some((tx, rx)) = self.hook.lock().unwrap().take() {
                tx.send(()).unwrap();
                rx.recv().unwrap();
            }
            slot.write(self.val);
        }
        fn put_atomic(&mut self, _: &u64) -> bool {
            false
        }
        fn on_complete(&mut self, status: Status) {
            self.out.set(Some(status));
        }
    }
    let cold_bg = cold_arc.clone();
    let bg = std::thread::spawn(move || {
        let mut s = cold_bg.start_session();
        let mut op = SlowColdUpsert {
            key: 55_555,
            val: 1,
            out: Rc::default(),
            hook: Arc::new(Mutex::new(Some((r_tx, g_rx)))),
        };
        let out = op.out.clone();
        if s.upsert(&mut op, 1) == Status::Pending {
            assert!(s.complete_pending(true));
            assert_eq!(out.get(), Some(Status::Ok));
        }
    });
    r_rx.recv().unwrap();
    // Concurrent upsert wins the ColdIndex slot so the paused thread's CAS conflicts.
    let mut win = U64Op::new(55_555, 2);
    if session.upsert(&mut win, 3000) == Status::Pending {
        assert!(session.complete_pending(true));
    }
    g_tx.send(()).unwrap();
    bg.join().unwrap();

    let s: ColdStoreStats = cold_arc.stats();
    assert_eq!(
        s.data.reads.total, 1,
        "sub-reads must not inflate data.reads"
    );
    assert_eq!(s.data.reads.pending, 1);
    assert_eq!(s.data.rmws.total, 1);
    assert_eq!(s.data.rmws.pending, 1);
    assert!(s.data.rmws.iops >= 1);
    assert_eq!(s.data.deletes.total, 1);
    assert_eq!(s.data.deletes.pending, 1);
    assert!(s.data.deletes.iops >= 1);
    assert_eq!(s.data.conditional_inserts.op.total, 2);
    assert_eq!(s.data.conditional_inserts.copied, 1);
    assert!(
        s.data.upserts.per_req_record_invalidations[1..]
            .iter()
            .sum::<u64>()
            >= 1,
        "ColdStore CAS conflict must record invalidation even after read_only advances"
    );
    assert_op_invariants(&s.data.reads, false);
    assert_op_invariants(&s.data.upserts, true);
    assert_op_invariants(&s.data.rmws, true);
    assert_op_invariants(&s.data.deletes, true);
    assert_op_invariants(&s.data.conditional_inserts.op, true);

    // Verify ColdStoreStats formatting omits HASH INDEX from data section.
    let mut buf = Vec::new();
    cold_arc.write_stats(&mut buf).unwrap();
    let text = String::from_utf8(buf).unwrap();
    let data_section = text
        .split("########## COLD INDEX #########")
        .next()
        .unwrap();
    assert!(!data_section.contains("HASH INDEX"));
    assert!(text.contains("########## COLD INDEX #########"));

    cold_arc.disable_stats_collection();
    assert!(!cold_arc.stats_collection_enabled());
    cold_arc.enable_stats_collection();
    cold_arc.reset_stats();
    assert_eq!(cold_arc.stats().data.reads.total, 0);
}

#[test]
fn f2_stats_routing_cross_tier_rmw_compaction_and_read_cache() {
    let dir = temp_dir("f2-stats");
    let _guard = TempDirGuard(dir.clone());

    let hot_dev = Arc::new(FileDevice::open(dir.join("hot_log"), 16, 2).unwrap());
    let hot = FasterKv::<u64, u64>::with_read_cache(
        StoreConfig {
            index_buckets: 64,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        hot_dev,
        ReadCacheConfig {
            pre_allocate: true,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.25,
            },
        },
    );
    let cold = ColdStore::<u64, u64>::open(
        dir.join("cold"),
        ColdStoreConfig {
            index_buckets: 64,
            index_log: SMALL_LOG,
            data_log: SMALL_LOG,
            ..Default::default()
        },
    )
    .unwrap();
    let f2 = F2Kv::new(hot, cold);
    assert!(f2.stats_collection_enabled());

    {
        let mut session = f2.start_session();
        // Key 1 and key 2 in hot log, then push to safe_read_only and compact hot -> cold!
        assert_eq!(session.upsert(&mut U64Op::new(1, 10), 1), Status::Ok);
        assert_eq!(session.upsert(&mut U64Op::new(2, 20), 2), Status::Ok);
        for k in 10..=1000u64 {
            assert_eq!(session.upsert(&mut U64Op::new(k, k), k), Status::Ok);
        }
        // Sync hot RMW hit on key 1000.
        assert_eq!(session.rmw(&mut U64Op::new(1000, 1), 1600), Status::Ok);
        session.refresh();
    }

    let hot_until = f2.hot_read_only_compaction_limit();
    let _ = f2.compact_hot(hot_until, 1).unwrap();

    let rmw2_pending = {
        let mut session = f2.start_session();
        // Cold fallback read for key 1 (populates hot read cache).
        let mut r1 = U64Op::new(1, 0);
        let r1_out = r1.out.clone();
        if session.read(&mut r1, 700) == Status::Pending {
            assert!(session.complete_pending(true));
            assert_eq!(r1_out.get(), Some((Status::Ok, 10)));
        } else {
            assert_eq!(r1.value, 10);
        }

        // Cross-tier RMW on key 2 (cold -> hot publish) without double-counting!
        let mut rmw2 = U64Op::new(2, 7);
        let rmw2_out = rmw2.out.clone();
        let rmw2_pending = session.rmw(&mut rmw2, 701) == Status::Pending;
        if rmw2_pending {
            assert!(session.complete_pending(true));
            assert_eq!(rmw2_out.get().unwrap().0, Status::Ok);
        }
        let mut verify2 = U64Op::new(2, 0);
        assert_eq!(session.read(&mut verify2, 702), Status::Ok);
        assert_eq!(verify2.value, 27);

        // Pending cross-tier RMW: put key 3 in hot + colliding key 4 on hot disk so hot lookup
        // for key 3 goes Pending -> NotFound -> cold read -> hot publish!
        // First use a key whose hot bucket has an evicted entry in `hot` AND lives in `cold`.
        let hot_colliding = find_same_bucket_tag_keys(2, 64);
        assert_eq!(
            session.upsert(&mut U64Op::new(hot_colliding[0], 50), 800),
            Status::Ok
        );
        // Push hot_colliding[0] to cold, then re-insert hot_colliding[1] in hot and evict it to hot disk.
        for k in 2000..=3000u64 {
            assert_eq!(session.upsert(&mut U64Op::new(k, k), k), Status::Ok);
        }
        session.refresh();
        rmw2_pending
    };
    let hot_until2 = f2.hot_read_only_compaction_limit();
    let _ = f2.compact_hot(hot_until2, 1).unwrap();
    {
        let hot_colliding = find_same_bucket_tag_keys(2, 64);
        let mut session = f2.start_session();
        assert_eq!(
            session.upsert(&mut U64Op::new(hot_colliding[1], 60), 4000),
            Status::Ok
        );
        for k in 4001..=5000u64 {
            assert_eq!(session.upsert(&mut U64Op::new(k, k), k), Status::Ok);
        }
        session.refresh();
        // Now hot_colliding[0] is in cold, while its hot bucket points to hot_colliding[1] on hot disk!
        // RMW on hot_colliding[0] MUST go Pending on hot disk -> fallback to cold -> publish!
        let mut pending_rmw = U64Op::new(hot_colliding[0], 9);
        let pending_out = pending_rmw.out.clone();
        assert_eq!(session.rmw(&mut pending_rmw, 5001), Status::Pending);
        assert!(session.complete_pending(true));
        assert_eq!(pending_out.get().unwrap().0, Status::Ok);
    }

    let stats: F2Stats = f2.stats();
    assert_op_invariants(&stats.hot.reads, false);
    assert_op_invariants(&stats.hot.upserts, true);
    assert_op_invariants(&stats.hot.rmws, true);
    assert_eq!(stats.hot.rmws.total, 3, "1 hot RMW + 2 cross-tier RMWs");
    assert_eq!(stats.hot.rmws.sync, 1 + u64::from(!rmw2_pending));
    assert_eq!(stats.hot.rmws.pending, 1 + u64::from(rmw2_pending));
    assert!(stats.cold.data.reads.total >= 3);
    assert!(stats.cold.data.conditional_inserts.copied >= 2);
    assert!(stats.hot.read_cache.is_some());

    let mut buf = Vec::new();
    f2.write_stats(&mut buf).unwrap();
    let text = String::from_utf8(buf).unwrap();
    assert!(text.contains("HOT  LOG"));
    assert!(text.contains("COLD LOG"));

    f2.disable_stats_collection();
    assert!(!f2.stats_collection_enabled());
    f2.enable_stats_collection();
    assert!(f2.stats_collection_enabled());
    f2.reset_stats();
    let reset = f2.stats();
    assert_eq!(reset.hot.rmws.total, 0);
    assert_eq!(reset.cold.data.reads.total, 0);
}

#[test]
fn print_stats_writes_each_store_report_to_stderr() {
    let dir = TempDirGuard(temp_dir("stats-stderr"));
    let index = ColdIndex::open(
        dir.0.join("index"),
        ColdIndexConfig {
            index_buckets: 64,
            log: SMALL_LOG,
            ..Default::default()
        },
    )
    .unwrap();
    let store = F2Kv::<u64, u64>::open(rasterkv::F2Config {
        hot_index_buckets: 64,
        cold_index_buckets: 64,
        hot_log: SMALL_LOG,
        cold_index_log: SMALL_LOG,
        cold_log: SMALL_LOG,
        ..rasterkv::F2Config::new(dir.0.join("store"))
    })
    .unwrap();
    if std::env::var_os("RASTER_STATS_CHILD").is_some() {
        index.print_stats();
        store.hot_store().print_stats();
        store.cold_store().print_stats();
        store.print_stats();
        return;
    }
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args(["--exact", "print_stats_writes_each_store_report_to_stderr"])
        .env("RASTER_STATS_CHILD", "1")
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    let mut expected = Vec::new();
    index.write_stats(&mut expected).unwrap();
    store.hot_store().write_stats(&mut expected).unwrap();
    store.cold_store().write_stats(&mut expected).unwrap();
    store.write_stats(&mut expected).unwrap();
    assert!(!expected.is_empty());
    assert_eq!(
        String::from_utf8(output.stderr).unwrap(),
        String::from_utf8(expected).unwrap()
    );
}

#[test]
fn display_formatting_idle_and_populated_no_nan_or_inf() {
    let dir = temp_dir("display-fmt");
    let _guard = TempDirGuard(dir.clone());
    let device = Arc::new(FileDevice::open(dir.join("log"), 16, 2).unwrap());
    let store = FasterKv::<u64, u64>::with_read_cache(
        StoreConfig {
            index_buckets: 64,
            log: SMALL_LOG,
            ..StoreConfig::default()
        },
        device,
        ReadCacheConfig {
            pre_allocate: false,
            log: SMALL_LOG,
        },
    );

    // Idle store formatting must not emit NaN/inf.
    let mut idle_buf = Vec::new();
    store.write_stats(&mut idle_buf).unwrap();
    let idle_text = String::from_utf8(idle_buf).unwrap();
    assert!(!idle_text.contains("NaN"));
    assert!(!idle_text.contains("inf"));
    assert!(!idle_text.contains("Inf"));

    // Populated store formatting checks all expected sections.
    let mut session = store.start_session();
    assert_eq!(session.upsert(&mut U64Op::new(1, 1), 1), Status::Ok);
    assert_eq!(session.read(&mut U64Op::new(1, 0), 2), Status::Ok);
    assert_eq!(session.rmw(&mut U64Op::new(1, 1), 3), Status::Ok);
    assert_eq!(session.delete(&U64Op::new(1, 0), 4), Status::Ok);
    drop(session);

    let pop_text = store.stats().to_string();
    for header in [
        "==== READS ====",
        "==== UPSERTS ====",
        "==== RMWs ====",
        "==== DELETES ====",
        "=== Conditional Inserts ===",
        "=== Misc ===",
        "HASH INDEX",
        "READ CACHE",
    ] {
        assert!(pop_text.contains(header), "missing header {header}");
    }
    assert!(!pop_text.contains("NaN"));
    assert!(!pop_text.contains("inf"));
    assert!(!pop_text.contains("Inf"));

    let mut buffer = vec![0; pop_text.len()];
    for (end, _) in pop_text.match_indices('\n') {
        let mut sink = &mut buffer[..end];
        let error = store.write_stats(&mut sink).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::WriteZero);
        assert_eq!(&buffer[..end], &pop_text.as_bytes()[..end]);
    }
    store.write_stats(&mut buffer.as_mut_slice()).unwrap();
    assert_eq!(buffer, pop_text.as_bytes());

    // Verify helper types compile and format cleanly.
    let _: StoreStats = store.stats();
    let _ = PER_REQ_BUCKETS;
}
