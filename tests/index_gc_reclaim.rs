//! Stress and regression tests for overflow-bucket GC reclamation and
//! single-store chain-head delete elision (Issue #14).

mod common;

use common::varlen::{TestDirectory, VarKey, VarRequest, VarValue};
use rasterkv::{
    ColdStore, ColdStoreConfig, DeleteContext, DeleteOptions, F2Kv, F2Session, FasterKv,
    FileDevice, Key, KeyContext, LogConfig, ReadCacheConfig, ReadContext, ReadOptions, RmwContext,
    Session, Status, StoreConfig, UpsertContext, ValueSlot,
};
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

#[derive(Clone)]
struct Op {
    key: u64,
    value: u64,
    out: Rc<Cell<Option<(Status, u64)>>>,
}

impl Op {
    fn new(key: u64, value: u64) -> Self {
        Self {
            key,
            value,
            out: Rc::default(),
        }
    }
}

// SAFETY: The context owns a fixed-size integer key with stable bytes.
unsafe impl KeyContext<u64> for Op {
    fn key(&self) -> &u64 {
        &self.key
    }
}

// SAFETY: New values are fully initialized in their fixed-size slots; shared
// updates use atomics.
unsafe impl UpsertContext<u64, AtomicU64> for Op {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.value));
    }

    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.value, Ordering::Relaxed);
        true
    }
}

// SAFETY: Every destination is fully initialized and shared updates are atomic.
unsafe impl RmwContext<u64, AtomicU64> for Op {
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

impl ReadContext<u64, AtomicU64> for Op {
    fn get(&mut self, value: &AtomicU64) {
        self.value = value.load(Ordering::Relaxed);
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: fixed-size `AtomicU64` value uses the default tombstone size.
unsafe impl DeleteContext<u64> for Op {}

fn read_u64(session: &mut Session<'_, u64, AtomicU64>, key: u64, serial: u64) -> (Status, u64) {
    let mut op = Op::new(key, u64::MAX);
    let out = op.out.clone();
    match session.read(&mut op, serial) {
        Status::Pending => assert!(session.complete_pending(true)),
        status => ReadContext::on_complete(&mut op, status),
    }
    out.get().expect("read finished")
}

fn drive_gc_and_drain(
    store: &FasterKv<u64, AtomicU64>,
    session: &mut Session<'_, u64, AtomicU64>,
    target: rasterkv::Address,
) {
    let done = Arc::new(AtomicBool::new(false));
    let flag = done.clone();
    assert!(store.shift_begin_address(
        target,
        None,
        Some(Box::new(move || flag.store(true, Ordering::Release))),
    ));
    while !done.load(Ordering::Acquire) {
        session.complete_pending(false);
        session.refresh();
    }
    // One more refresh moves the session past the retirement epoch so
    // `LightEpoch::drain` executes the deferred bucket-free action.
    session.refresh();
}

#[test]
fn high_churn_shift_begin_address_reclaims_overflow_buckets() {
    let dir = TestDirectory::new("index-gc-high-churn");
    let store = FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 16,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 16,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        },
        Arc::new(FileDevice::open(dir.0.join("log"), 14, 1).unwrap()),
    );
    let mut session = store.start_session();
    assert_eq!(store.index_overflow_buckets().unwrap(), 0);

    // 16 primary buckets * 7 = 112 primary slots; 1,500 keys create ~200 overflow buckets.
    const CHURN_KEYS: u64 = 1_500;
    const RETAINED_KEYS: u64 = 16;
    for k in 0..CHURN_KEYS {
        assert_eq!(session.upsert(&mut Op::new(k, k + 1), k), Status::Ok);
    }
    let peak_overflow = store.index_overflow_buckets().unwrap();
    assert!(
        peak_overflow >= 100,
        "expected substantial overflow chain growth, got {peak_overflow}"
    );

    let cut = store.tail_address();
    for k in CHURN_KEYS..CHURN_KEYS + RETAINED_KEYS {
        assert_eq!(session.upsert(&mut Op::new(k, k + 1), k), Status::Ok);
    }
    let tail = store.tail_address();
    store.shift_read_only_to(tail);
    while store.safe_read_only_address() < tail {
        session.refresh();
    }

    drive_gc_and_drain(&store, &mut session, cut);

    let stats = store.index_stats().unwrap();
    assert_eq!(stats.primary_buckets, 16);
    assert!(
        stats.overflow_buckets <= RETAINED_KEYS,
        "at most one overflow bucket per retained key should remain, got {stats:?}"
    );
    assert_eq!(stats.pending_reclaim_overflow_buckets, 0);
    assert!(stats.reclaimed_overflow_buckets >= peak_overflow - RETAINED_KEYS);

    // Retained keys stay readable; truncated keys return NotFound.
    for k in CHURN_KEYS..CHURN_KEYS + RETAINED_KEYS {
        assert_eq!(read_u64(&mut session, k, k), (Status::Ok, k + 1));
    }
    for k in (0..CHURN_KEYS).step_by(50) {
        assert_eq!(read_u64(&mut session, k, k).0, Status::NotFound);
    }

    // Shift past the remaining retained keys so every overflow bucket reclaims to 0.
    drive_gc_and_drain(&store, &mut session, tail);
    let final_stats = store.index_stats().unwrap();
    assert_eq!(final_stats.overflow_buckets, 0);
    assert_eq!(final_stats.pending_reclaim_overflow_buckets, 0);
    assert!(final_stats.reclaimed_overflow_buckets >= peak_overflow);
}

#[test]
fn concurrent_high_churn_reads_writes_deletes_and_gc_reclaims_overflow_buckets() {
    let dir = TestDirectory::new("index-gc-concurrent");
    let store = Arc::new(FasterKv::<u64, AtomicU64>::with_device(
        StoreConfig {
            index_buckets: 32,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 8,
                mutable_fraction: 0.5,
            },
            ..Default::default()
        },
        Arc::new(FileDevice::open(dir.0.join("log"), 14, 1).unwrap()),
    ));

    let stop = Arc::new(AtomicBool::new(false));
    let gc_runs = Arc::new(AtomicU64::new(0));

    // Workers concurrently upsert, RMW, delete, and read across overlapping key ranges
    // while `block_allocate` wraps pages and triggers epoch refreshes.
    const WORKERS: u64 = 4;
    let ready = Arc::new(std::sync::Barrier::new(WORKERS as usize + 1));
    let workers: Vec<_> = (0..WORKERS)
        .map(|tid| {
            let store = store.clone();
            let ready = ready.clone();
            std::thread::spawn(move || {
                let mut session = store.start_session();
                ready.wait();
                let mut serial = 0u64;
                for round in 0..8u64 {
                    let base = tid * 10_000 + round * 300;
                    for i in 0..240u64 {
                        serial += 1;
                        let key = base + i;
                        assert_eq!(
                            session.upsert(&mut Op::new(key, key ^ 0x55), serial),
                            Status::Ok
                        );
                        if i % 3 == 0 {
                            serial += 1;
                            let mut inc = Op::new(key, 1);
                            match session.rmw(&mut inc, serial) {
                                Status::Ok => {}
                                Status::Pending => assert!(session.complete_pending(true)),
                                other => panic!("unexpected rmw status: {other:?}"),
                            }
                        }
                        if i % 5 == 0 {
                            serial += 1;
                            let status = session.delete(&Op::new(key, 0), serial);
                            assert!(matches!(
                                status,
                                Status::Ok | Status::NotFound | Status::Pending
                            ));
                            if status == Status::Pending {
                                assert!(session.complete_pending(true));
                            }
                        }
                        if i % 4 == 0 {
                            serial += 1;
                            let _ = read_u64(&mut session, key, serial);
                        }
                        if i % 32 == 0 {
                            session.complete_pending(false);
                            session.refresh();
                        }
                    }
                    session.complete_pending(true);
                    session.refresh();
                }
            })
        })
        .collect();

    let driver = {
        let store = store.clone();
        let stop = stop.clone();
        let gc_runs = gc_runs.clone();
        let ready = ready.clone();
        std::thread::spawn(move || {
            let mut session = store.start_session();
            ready.wait();
            while !stop.load(Ordering::Acquire) {
                let safe_ro = store.safe_read_only_address();
                let begin = store.begin_address();
                if safe_ro > begin && store.shift_begin_address(safe_ro, None, None) {
                    gc_runs.fetch_add(1, Ordering::AcqRel);
                }
                session.complete_pending(false);
                session.refresh();
                std::thread::yield_now();
            }
            while store.system_state().phase != rasterkv::Phase::Rest {
                session.complete_pending(false);
                session.refresh();
            }
        })
    };

    for worker in workers {
        worker.join().unwrap();
    }
    stop.store(true, Ordering::Release);
    driver.join().unwrap();

    // Final flush + GC + epoch drain must reclaim every overflow bucket.
    let mut session = store.start_session();
    let tail = store.tail_address();
    store.shift_read_only_to(tail);
    while store.safe_read_only_address() < tail {
        session.refresh();
    }
    drive_gc_and_drain(&store, &mut session, tail);

    let stats = store.index_stats().unwrap();
    assert_eq!(
        stats.overflow_buckets, 0,
        "all overflow buckets should reclaim: {stats:?}"
    );
    assert_eq!(stats.pending_reclaim_overflow_buckets, 0);
    assert!(
        stats.reclaimed_overflow_buckets > 0,
        "expected overflow buckets to be reclaimed during stress run: {stats:?}"
    );
}

#[test]
fn single_store_delete_elides_sole_mutable_head_and_gc_reclaims_buckets() {
    let store = FasterKv::<u64, AtomicU64>::new(StoreConfig {
        index_buckets: 8,
        log: LogConfig {
            page_bits: 16,
            memory_pages: 8,
            mutable_fraction: 0.9,
        },
        ..Default::default()
    });
    let mut session = store.start_session();

    // Insert 200 keys into 8 primary buckets (56 primary slots => >20 overflow buckets).
    const KEYS: u64 = 200;
    for k in 0..KEYS {
        assert_eq!(session.upsert(&mut Op::new(k, k + 10), k), Status::Ok);
    }
    let peak_overflow = store.index_overflow_buckets().unwrap();
    assert!(
        peak_overflow >= 20,
        "expected >= 20 overflow buckets, got {peak_overflow}"
    );

    // Single-store delete (FORCE == false) on sole mutable heads elides every slot.
    for k in 0..KEYS {
        assert_eq!(session.delete(&Op::new(k, 0), KEYS + k), Status::Ok);
    }
    let dist = store.index_distribution().unwrap();
    assert_eq!(
        dist.get(&0),
        Some(&8),
        "all 8 primary bucket chains should have 0 live entries after elision: {dist:?}"
    );
    for k in 0..KEYS {
        assert_eq!(read_u64(&mut session, k, 2 * KEYS + k).0, Status::NotFound);
    }

    // Even without shifting `begin` past the deleted mutable records, running GC
    // at the current `begin` reclaims all now-empty overflow buckets.
    let current_begin = store.begin_address();
    drive_gc_and_drain(&store, &mut session, current_begin);
    let stats = store.index_stats().unwrap();
    assert_eq!(stats.overflow_buckets, 0);
    assert_eq!(stats.pending_reclaim_overflow_buckets, 0);
    assert_eq!(stats.reclaimed_overflow_buckets, peak_overflow);
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct CollidingKey(u64);

// SAFETY: fixed-size integer key with stable byte layout and deterministic hash.
unsafe impl Key for CollidingKey {
    fn hash(&self) -> u64 {
        // Keys 1 and 2 share bucket 1 and tag 3; key 3 has distinct tag 4 in bucket 1.
        match self.0 {
            1 | 2 => (3u64 << 48) | 1,
            _ => (4u64 << 48) | 1,
        }
    }
}

#[derive(Clone)]
struct CollidingOp {
    key: CollidingKey,
    value: u64,
    out: Rc<Cell<Option<(Status, u64)>>>,
}

impl CollidingOp {
    fn new(key: u64, value: u64) -> Self {
        Self {
            key: CollidingKey(key),
            value,
            out: Rc::default(),
        }
    }
}

// SAFETY: owns a complete fixed-size CollidingKey.
unsafe impl KeyContext<CollidingKey> for CollidingOp {
    fn key(&self) -> &CollidingKey {
        &self.key
    }
}

// SAFETY: writes a complete u64 value and declines shared mutation.
unsafe impl UpsertContext<CollidingKey, u64> for CollidingOp {
    fn put(&mut self, slot: ValueSlot<'_, u64>) {
        slot.write(self.value);
    }

    fn put_atomic(&mut self, _: &u64) -> bool {
        false
    }
}

impl ReadContext<CollidingKey, u64> for CollidingOp {
    fn get(&mut self, value: &u64) {
        self.value = *value;
    }

    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.value)));
    }
}

// SAFETY: fixed-size `u64` value uses the default tombstone size.
unsafe impl DeleteContext<CollidingKey> for CollidingOp {}

#[test]
fn single_store_delete_preserves_collision_chain_force_tombstone_and_read_cache() {
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 4,
        mutable_fraction: 0.5,
    };
    let dir = TestDirectory::new("index-delete-elision-guards");
    let store = FasterKv::<CollidingKey, u64>::with_read_cache(
        StoreConfig {
            index_buckets: 16,
            log,
            ..Default::default()
        },
        Arc::new(FileDevice::open(dir.0.join("log"), 14, 1).unwrap()),
        ReadCacheConfig {
            pre_allocate: false,
            log,
        },
    );
    let mut session = store.start_session();

    // Case A: Hash-colliding keys sharing bucket+tag (previous >= begin).
    // Deleting the head (key 2) must NOT elide the slot so key 1 remains reachable.
    assert_eq!(session.upsert(&mut CollidingOp::new(1, 111), 1), Status::Ok);
    assert_eq!(session.upsert(&mut CollidingOp::new(2, 222), 2), Status::Ok);
    assert_eq!(session.delete(&CollidingOp::new(2, 0), 3), Status::Ok);

    let mut r2 = CollidingOp::new(2, 0);
    assert_eq!(session.read(&mut r2, 4), Status::NotFound);
    let mut r1 = CollidingOp::new(1, 0);
    assert_eq!(session.read(&mut r1, 5), Status::Ok);
    assert_eq!(r1.value, 111);

    // Case B: `force_tombstone: true` on a sole mutable head (previous == INVALID < begin)
    // must NEVER elide the slot; `abort_if_tombstone` must still observe `Status::Aborted`.
    assert_eq!(session.upsert(&mut CollidingOp::new(3, 333), 6), Status::Ok);
    assert_eq!(
        session.delete_with_options(
            &CollidingOp::new(3, 0),
            7,
            DeleteOptions {
                force_tombstone: true,
            },
        ),
        Status::Ok
    );
    let mut r3 = CollidingOp::new(3, 0);
    assert_eq!(
        session.read_with_options(
            &mut r3,
            8,
            ReadOptions {
                abort_if_tombstone: true,
            },
        ),
        Status::Aborted
    );

    // Case C: Read-cache entry in front of a mutable head whose `previous < begin`.
    // Every elision condition except `slot.entry.address() == address` holds; deleting
    // the mutable key must NOT elide the read-cache head.
    let dir_rc = TestDirectory::new("index-delete-elision-rc");
    let store_rc = FasterKv::<CollidingKey, u64>::with_read_cache(
        StoreConfig {
            index_buckets: 16,
            log,
            ..Default::default()
        },
        Arc::new(FileDevice::open(dir_rc.0.join("log"), 14, 1).unwrap()),
        ReadCacheConfig {
            pre_allocate: false,
            log,
        },
    );
    let mut rc_session = store_rc.start_session();
    assert_eq!(
        rc_session.upsert(&mut CollidingOp::new(1, 111), 1),
        Status::Ok
    );
    // Pad with unrelated keys so key 1 flushes to disk (`< head <= safe_read_only`).
    let mut serial = 1u64;
    let mut pad = 100u64;
    while store_rc.head_address() <= store_rc.begin_address() {
        serial += 1;
        pad += 1;
        assert_eq!(
            rc_session.upsert(&mut CollidingOp::new(pad, pad), serial),
            Status::Ok
        );
        rc_session.refresh();
    }
    let cut_after_k1 = store_rc.safe_read_only_address();
    // Insert colliding key 2 in the mutable region (`>= read_only`, `previous = disk(key 1) < cut`).
    serial += 1;
    assert_eq!(
        rc_session.upsert(&mut CollidingOp::new(2, 222), serial),
        Status::Ok
    );
    // Read key 1 from disk to install `RC(key 1)` at the bucket head in front of mutable key 2.
    serial += 1;
    let mut r1_disk = CollidingOp::new(1, 0);
    let out = r1_disk.out.clone();
    assert_eq!(rc_session.read(&mut r1_disk, serial), Status::Pending);
    assert!(rc_session.complete_pending(true));
    assert_eq!(out.get(), Some((Status::Ok, 111)));

    // Advance `begin` past key 1's disk address while keeping mutable key 2 `>= begin`
    // and `>= read_only`, so `key 2.previous < begin` while `RC(key 1)` stays valid.
    let gc_done = Arc::new(AtomicBool::new(false));
    let flag = gc_done.clone();
    assert!(store_rc.shift_begin_address(
        cut_after_k1,
        None,
        Some(Box::new(move || flag.store(true, Ordering::Release))),
    ));
    while !gc_done.load(Ordering::Acquire) {
        rc_session.complete_pending(false);
        rc_session.refresh();
    }

    // Delete mutable key 2 (`FORCE == false`, `previous < begin`, `address >= read_only`,
    // `slot.entry.address() == RC(key 1) != address`): MUST NOT elide `RC(key 1)`.
    serial += 1;
    assert_eq!(
        rc_session.delete(&CollidingOp::new(2, 0), serial),
        Status::Ok
    );
    serial += 1;
    let mut r2_after = CollidingOp::new(2, 0);
    assert_eq!(rc_session.read(&mut r2_after, serial), Status::NotFound);
    serial += 1;
    let mut r1_rc = CollidingOp::new(1, 0);
    assert_eq!(rc_session.read(&mut r1_rc, serial), Status::Ok);
    assert_eq!(r1_rc.value, 111);
}

fn read_f2(
    session: &mut F2Session<'_, VarKey, VarValue>,
    key: u64,
    serial: u64,
) -> (Status, Vec<u8>) {
    let mut request = VarRequest::<false>::new(key, 73, 0);
    let status = session.read(&mut request, serial);
    if status == Status::Pending {
        assert!(session.complete_pending(true));
    } else {
        ReadContext::on_complete(&mut request, status);
    }
    request.out.borrow_mut().take().expect("completed f2 read")
}

#[test]
fn f2_tombstone_shadowing_intact_on_mutable_hot_overwrite_and_hot_gc_reclaims_overflow() {
    let dir = TestDirectory::new("f2-tombstone-and-overflow-reclaim");
    let hot_log = LogConfig {
        page_bits: 12,
        memory_pages: 8,
        mutable_fraction: 0.5,
    };
    let cold_log = LogConfig {
        page_bits: 12,
        memory_pages: 8,
        mutable_fraction: 0.5,
    };
    let cold = ColdStore::<VarKey, VarValue>::open(
        &dir.0,
        ColdStoreConfig {
            index_buckets: 256,
            index_log: cold_log,
            data_log: cold_log,
            ..Default::default()
        },
    )
    .unwrap();
    let hot = FasterKv::<VarKey, VarValue>::open(StoreConfig {
        index_buckets: 16,
        filepath: Some(dir.0.join("hot")),
        log: hot_log,
        ..Default::default()
    })
    .unwrap();
    let store = F2Kv::new(hot, cold);

    let mut session = store.try_start_session().unwrap();
    let mut serial = 0u64;

    // Seed 200 keys into hot and compact them into cold storage.
    for key in 0..200u64 {
        serial += 1;
        let mut req = VarRequest::<false>::new(key, 73, 120);
        req.data.fill((key % 251) as u8);
        assert_eq!(session.upsert(&mut req, serial), Status::Ok);
    }
    // Push more transient keys so hot spills past safe_head and grows overflow buckets.
    for key in 1_000..1_600u64 {
        serial += 1;
        let mut req = VarRequest::<false>::new(key, 73, 120);
        req.data.fill(7);
        assert_eq!(session.upsert(&mut req, serial), Status::Ok);
    }
    session.refresh();
    let peak_hot_overflow = store.hot_index_stats().unwrap().overflow_buckets;
    assert!(
        peak_hot_overflow >= 50,
        "expected hot overflow growth, got {peak_hot_overflow}"
    );

    let limit = store.hot_compaction_limit();
    let _ = store.compact_hot(limit, 2).unwrap();
    session.refresh();

    // Verify keys 0..200 are now in cold and readable.
    for key in 0..200u64 {
        serial += 1;
        let (status, data) = read_f2(&mut session, key, serial);
        assert_eq!(status, Status::Ok, "key {key} should be readable from cold");
        assert_eq!(data, vec![(key % 251) as u8; 120]);
    }

    // Overwrite keys 0..50 in hot: each creates a SOLE mutable hot record with
    // `previous == Address::INVALID < hot.begin` (the exact case that MUST NOT
    // be elided under F2's `FORCE == true`!).
    for key in 0..50u64 {
        serial += 1;
        let mut req = VarRequest::<false>::new(key, 73, 64);
        req.data.fill(0xAB);
        assert_eq!(session.upsert(&mut req, serial), Status::Ok);
    }
    // Delete both hot-overwritten keys (0..50) and cold-only keys (50..100).
    for key in 0..100u64 {
        serial += 1;
        let req = VarRequest::<false>::new(key, 73, 0);
        assert_eq!(session.delete(&req, serial), Status::Ok);
    }

    // Tombstone shadowing MUST block cold fallback immediately!
    for key in 0..100u64 {
        serial += 1;
        let (status, _) = read_f2(&mut session, key, serial);
        assert_eq!(
            status,
            Status::NotFound,
            "deleted key {key} must not resurrect from cold"
        );
    }
    for key in 100..200u64 {
        serial += 1;
        let (status, data) = read_f2(&mut session, key, serial);
        assert_eq!(status, Status::Ok);
        assert_eq!(data, vec![(key % 251) as u8; 120]);
    }

    // Spill the hot tombstones into cold via another `compact_hot` and verify
    // both tombstone persistence AND hot overflow-bucket reclamation!
    for key in 2_000..2_600u64 {
        serial += 1;
        let mut req = VarRequest::<false>::new(key, 73, 120);
        req.data.fill(9);
        assert_eq!(session.upsert(&mut req, serial), Status::Ok);
    }
    session.refresh();
    let limit = store.hot_compaction_limit();
    let _ = store.compact_hot(limit, 2).unwrap();
    session.refresh();

    let stats = store.hot_index_stats().unwrap();
    assert_eq!(stats.pending_reclaim_overflow_buckets, 0);
    assert!(
        stats.reclaimed_overflow_buckets >= 50,
        "expected hot overflow buckets reclaimed across compact_hot: {stats:?}"
    );

    // Deleted keys 0..100 must STILL be NotFound after migrating tombstones to cold!
    for key in 0..100u64 {
        serial += 1;
        let (status, _) = read_f2(&mut session, key, serial);
        assert_eq!(
            status,
            Status::NotFound,
            "deleted key {key} must stay hidden after compact_hot"
        );
    }
    for key in 100..200u64 {
        serial += 1;
        let (status, data) = read_f2(&mut session, key, serial);
        assert_eq!(status, Status::Ok);
        assert_eq!(data, vec![(key % 251) as u8; 120]);
    }
}

#[test]
fn f2_concurrent_churn_delete_and_compact_hot_preserves_tombstones_and_reclaims_overflow() {
    let dir = TestDirectory::new("f2-concurrent-gc-tombstone");
    let log = LogConfig {
        page_bits: 12,
        memory_pages: 8,
        mutable_fraction: 0.5,
    };
    let cold = ColdStore::<VarKey, VarValue>::open(
        &dir.0,
        ColdStoreConfig {
            index_buckets: 256,
            index_log: log,
            data_log: log,
            ..Default::default()
        },
    )
    .unwrap();
    let hot = FasterKv::<VarKey, VarValue>::open(StoreConfig {
        index_buckets: 16,
        filepath: Some(dir.0.join("hot")),
        log,
        ..Default::default()
    })
    .unwrap();
    let store = Arc::new(F2Kv::new(hot, cold));

    // Seed 60 keys into cold, then overwrite keys 0..30 in hot and delete them.
    {
        let mut session = store.try_start_session().unwrap();
        let mut serial = 0u64;
        for key in 0..60u64 {
            serial += 1;
            let mut req = VarRequest::<false>::new(key, 73, 120);
            req.data.fill(key as u8);
            assert_eq!(session.upsert(&mut req, serial), Status::Ok);
        }
        for key in 1_000..1_400u64 {
            serial += 1;
            let mut req = VarRequest::<false>::new(key, 73, 120);
            req.data.fill(3);
            assert_eq!(session.upsert(&mut req, serial), Status::Ok);
        }
        session.refresh();
        let limit = store.hot_compaction_limit();
        let _ = store.compact_hot(limit, 2).unwrap();
        session.refresh();

        for key in 0..30u64 {
            serial += 1;
            let mut req = VarRequest::<false>::new(key, 73, 64);
            req.data.fill(0xFE);
            assert_eq!(session.upsert(&mut req, serial), Status::Ok);
            serial += 1;
            assert_eq!(session.delete(&req, serial), Status::Ok);
        }
    }

    let stop = Arc::new(AtomicBool::new(false));
    let ready = Arc::new(std::sync::Barrier::new(4));
    let compactor = {
        let store = store.clone();
        let stop = stop.clone();
        let ready = ready.clone();
        std::thread::spawn(move || {
            ready.wait();
            while !stop.load(Ordering::Acquire) {
                let limit = store.hot_compaction_limit();
                let _ = store.compact_hot(limit, 1);
                std::thread::yield_now();
            }
        })
    };

    // Workers concurrently churn transient keys while continuously verifying that
    // deleted keys 0..30 never resurrect and live cold keys 30..60 stay intact.
    let workers: Vec<_> = (0..3u64)
        .map(|tid| {
            let store = store.clone();
            let ready = ready.clone();
            std::thread::spawn(move || {
                let mut session = store.try_start_session().unwrap();
                ready.wait();
                let mut serial = 0u64;
                for round in 0..4u64 {
                    for i in 0..120u64 {
                        serial += 1;
                        let key = 5_000 + tid * 10_000 + round * 200 + i;
                        let mut req = VarRequest::<false>::new(key, 73, 120);
                        req.data.fill((i & 0xFF) as u8);
                        assert_eq!(session.upsert(&mut req, serial), Status::Ok);
                        if i % 6 == 0 {
                            serial += 1;
                            let deleted = i % 30;
                            assert_eq!(
                                read_f2(&mut session, deleted, serial).0,
                                Status::NotFound,
                                "deleted key {deleted} resurrected under concurrent F2 compaction"
                            );
                            serial += 1;
                            let live = 30 + (i % 30);
                            let (status, data) = read_f2(&mut session, live, serial);
                            assert_eq!(status, Status::Ok);
                            assert_eq!(data, vec![live as u8; 120]);
                        }
                    }
                    session.refresh();
                }
            })
        })
        .collect();

    for w in workers {
        w.join().unwrap();
    }
    stop.store(true, Ordering::Release);
    compactor.join().unwrap();

    let limit = store.hot_compaction_limit();
    let _ = store.compact_hot(limit, 2).unwrap();
    let mut session = store.try_start_session().unwrap();
    session.refresh();

    let stats = store.hot_index_stats().unwrap();
    assert_eq!(stats.pending_reclaim_overflow_buckets, 0);
    assert!(
        stats.reclaimed_overflow_buckets > 0,
        "expected hot overflow buckets reclaimed during concurrent F2 churn: {stats:?}"
    );
    for key in 0..30u64 {
        assert_eq!(read_f2(&mut session, key, key + 1).0, Status::NotFound);
    }
    for key in 30..60u64 {
        let (status, data) = read_f2(&mut session, key, key + 1);
        assert_eq!(status, Status::Ok);
        assert_eq!(data, vec![key as u8; 120]);
    }
}
