//! Read cache, after FASTER's read-cache tests.
use raster::core::LogConfig;
use raster::core::Phase;
use raster::core::address::Address;
use raster::core::device::FileDevice;
use raster::core::*;
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone)]
struct Op {
    key: u64,
    input: u64,
    out: Rc<Cell<Option<(Status, u64)>>>,
}
impl Op {
    fn new(key: u64, input: u64) -> Self {
        Self {
            key,
            input,
            out: Rc::default(),
        }
    }
}
// SAFETY: The context owns a fixed-size integer key with stable bytes;
// default hashing, equality and copying use that complete field.
unsafe impl KeyContext<u64> for Op {
    fn key(&self) -> &u64 {
        &self.key
    }
}
impl ReadContext<u64, AtomicU64> for Op {
    fn get(&mut self, value: &AtomicU64) {
        self.input = value.load(Ordering::Relaxed);
    }
    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, self.input)));
    }
}
// SAFETY: New values are fully initialized in their fixed-size slots;
// in-place updates use atomics or decline mutation of shared values.
unsafe impl UpsertContext<u64, AtomicU64> for Op {
    fn put(&mut self, slot: ValueSlot<'_, AtomicU64>) {
        slot.write(AtomicU64::new(self.input));
    }
    fn put_atomic(&mut self, value: &AtomicU64) -> bool {
        value.store(self.input, Ordering::Relaxed);
        true
    }
}
// SAFETY: New values are fully initialized in their fixed-size slots;
// in-place updates use atomics or decline mutation of shared values.
unsafe impl RmwContext<u64, AtomicU64> for Op {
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
}
// SAFETY: The tombstone size matches the value header initialized by the store.
unsafe impl DeleteContext<u64> for Op {}

type Store = FasterKv<u64, AtomicU64>;

fn temp_dir(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("raster-rc-{name}-{}", std::process::id()))
}

/// A log of 16 4 KiB frames and a read cache of 4 such frames, so both
/// evict constantly.
fn store(dir: &std::path::Path, buckets: u64) -> Store {
    let device = Arc::new(FileDevice::open(dir, 16, 2).unwrap());
    FasterKv::with_read_cache(
        StoreConfig {
            index_buckets: buckets,
            filepath: None,
            device: raster::DeviceOptions {
                pre_allocate: true,
                ..Default::default()
            },
            read_cache: None,
            auto_compaction: None,
            log_size_budget: 0,
            checkpoint_dir: Some(dir.join("checkpoints")),
            log: LogConfig {
                page_bits: 12,
                memory_pages: 16,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        },
        device,
        ReadCacheConfig {
            pre_allocate: true,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 4,
                mutable_fraction: 0.5,
            },
        },
    )
}

fn fresh_store(name: &str, buckets: u64) -> (std::path::PathBuf, Store) {
    let dir = temp_dir(name);
    let _ = std::fs::remove_dir_all(&dir);
    let store = store(&dir, buckets);
    (dir, store)
}

/// Reads `key`; the flag says whether it completed without going pending.
fn read(session: &mut Session<'_, u64, AtomicU64>, key: u64) -> (Status, u64, bool) {
    let mut op = Op::new(key, u64::MAX);
    let out = op.out.clone();
    let immediate = match session.read(&mut op, key) {
        Status::Pending => {
            assert!(session.complete_pending(true));
            false
        }
        status => {
            ReadContext::on_complete(&mut op, status);
            true
        }
    };
    let (status, value) = out.get().expect("read finished");
    (status, value, immediate)
}

fn value(session: &mut Session<'_, u64, AtomicU64>, key: u64) -> (Status, u64) {
    let (status, value, _) = read(session, key);
    (status, value)
}

fn load(session: &mut Session<'_, u64, AtomicU64>, keys: u64) {
    for key in 0..keys {
        assert_eq!(session.upsert(&mut Op::new(key, key), key), Status::Ok);
    }
}

#[test]
fn cached_reads_complete_without_io_and_writes_invalidate() {
    let (dir, store) = fresh_store("basic", 1 << 12);
    const KEYS: u64 = 4_000;
    let mut session = store.start_session();
    load(&mut session, KEYS);
    // Key 0 is on the device: the first read goes pending, the second hits
    // the cache.
    assert_eq!(read(&mut session, 0), (Status::Ok, 0, false));
    assert_eq!(read(&mut session, 0), (Status::Ok, 0, true));
    // Each kind of write replaces the cached copy.
    assert_eq!(session.upsert(&mut Op::new(0, 7), 0), Status::Ok);
    assert_eq!(read(&mut session, 0), (Status::Ok, 7, true));
    assert_eq!(read(&mut session, 1), (Status::Ok, 1, false));
    match session.rmw(&mut Op::new(1, 10), 0) {
        Status::Ok => {}
        Status::Pending => assert!(session.complete_pending(true)),
        status => panic!("rmw {status:?}"),
    }
    assert_eq!(value(&mut session, 1), (Status::Ok, 11));
    assert_eq!(read(&mut session, 2), (Status::Ok, 2, false));
    assert_eq!(session.delete(&Op::new(2, 0), 0), Status::Ok);
    assert_eq!(read(&mut session, 2).0, Status::NotFound);
    // Reading everything cycles the small cache many times over.
    for round in 0..2 {
        for key in 3..KEYS {
            assert_eq!(value(&mut session, key), (Status::Ok, key), "round {round}");
        }
    }
    drop(session);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

fn rmw(session: &mut Session<'_, u64, AtomicU64>, key: u64, input: u64, serial: u64) {
    match session.rmw(&mut Op::new(key, input), serial) {
        Status::Ok | Status::Pending => {}
        status => panic!("rmw {status:?}"),
    }
}

/// Starts a session once no state-machine action is running.
fn session(store: &Store) -> Session<'_, u64, AtomicU64> {
    loop {
        if let Some(session) = store.try_start_session() {
            return session;
        }
        std::thread::yield_now();
    }
}

#[test]
fn concurrent_reads_never_see_stale_cached_values() {
    let (dir, store) = fresh_store("busy", 1 << 10);
    const WRITERS: u64 = 2;
    const READERS: u64 = 2;
    const KEYS: u64 = 3_000;
    const ROUNDS: u64 = 20;
    std::thread::scope(|scope| {
        for t in 0..WRITERS {
            let store = &store;
            scope.spawn(move || {
                let mut session = session(store);
                for round in 0..ROUNDS {
                    for key in 0..KEYS {
                        rmw(&mut session, key, 1, (round * KEYS + key) * WRITERS + t);
                    }
                    session.complete_pending(false);
                }
                assert!(session.complete_pending(true));
            });
        }
        for t in 0..READERS {
            let store = &store;
            scope.spawn(move || {
                let mut session = session(store);
                // Each key's count only grows, so a reader seeing a smaller
                // value than before read a stale cached copy.
                let mut seen = vec![0u64; KEYS as usize];
                for round in 0..ROUNDS * 2 {
                    for i in 0..KEYS {
                        let key = (i * 7 + t + round) % KEYS;
                        let (status, value) = value(&mut session, key);
                        if status == Status::Ok {
                            assert!(value >= seen[key as usize], "key {key} went back");
                            seen[key as usize] = value;
                        } else {
                            assert_eq!(status, Status::NotFound);
                        }
                    }
                }
            });
        }
    });
    let mut session = store.start_session();
    for key in 0..KEYS {
        assert_eq!(
            value(&mut session, key),
            (Status::Ok, WRITERS * ROUNDS),
            "key {key}"
        );
    }
    drop(session);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

/// Loads keys, overwrites them, and reads them all so many index entries
/// point into the read cache.
fn populate(session: &mut Session<'_, u64, AtomicU64>, keys: u64) {
    load(session, keys);
    for key in 0..keys {
        assert_eq!(
            session.upsert(&mut Op::new(key, key + 1), keys + key),
            Status::Ok
        );
    }
    for key in (0..keys).rev() {
        assert_eq!(value(session, key), (Status::Ok, key + 1));
    }
    assert_eq!(read(session, 0), (Status::Ok, 1, true), "key 0 is cached");
}

#[test]
fn growth_drops_cached_entries_and_keeps_keys() {
    let (dir, store) = fresh_store("grow", 16);
    const KEYS: u64 = 4_000;
    let mut session = store.start_session();
    populate(&mut session, KEYS);
    assert!(store.grow_index(None));
    assert!(session.complete_pending(true));
    for key in 0..KEYS {
        assert_eq!(value(&mut session, key), (Status::Ok, key + 1), "key {key}");
    }
    drop(session);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn compaction_and_truncation_with_cached_entries() {
    let (dir, store) = fresh_store("compact", 1 << 10);
    const KEYS: u64 = 4_000;
    let mut session = store.start_session();
    populate(&mut session, KEYS);
    let result = session
        .compact(Address::MAX, true, 2, false)
        .expect("compaction succeeds");
    assert_eq!(result.checkpoint, None);
    for key in 0..KEYS {
        assert_eq!(value(&mut session, key), (Status::Ok, key + 1), "key {key}");
    }
    drop(session);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn checkpoint_writes_log_addresses_for_cached_entries() {
    let (dir, store) = fresh_store("ckpt", 1 << 10);
    const KEYS: u64 = 4_000;
    let token = {
        let mut session = store.start_session();
        populate(&mut session, KEYS);
        let token = store.checkpoint(None, None).expect("checkpoint starts");
        while store.system_state().phase != Phase::Rest {
            session.refresh();
        }
        token
    };
    drop(store);
    let mut store = self::store(&dir, 1 << 10);
    store.recover(token, token).expect("recovery succeeds");
    let mut session = store.start_session();
    for key in 0..KEYS {
        assert_eq!(value(&mut session, key), (Status::Ok, key + 1), "key {key}");
    }
    drop(session);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

mod common;
use common::varlen::{self as variable, TestDirectory};

#[test]
fn variable_cache_insert_evict_and_invalidate() {
    let dir = TestDirectory::new("cache-cycle");
    let store = variable::store(&dir, false, true);
    let mut session = store.start_session();
    for id in 0..600 {
        assert_eq!(
            session.upsert(&mut variable::request(id, 17 + id as usize % 811), id),
            Status::Ok
        );
    }
    let mut first = variable::request(0, 0);
    assert_eq!(
        first.read(&mut session, 600),
        (Status::Ok, vec![88; 17], true)
    );
    assert_eq!(
        first.read(&mut session, 601),
        (Status::Ok, vec![88; 17], false)
    );
    let mut update = variable::request(0, 999);
    update.data.fill(12);
    assert_eq!(session.upsert(&mut update, 602), Status::Ok);
    for id in 1..600 {
        assert_eq!(
            variable::request(id, 0).read(&mut session, 603 + id).1,
            vec![88; 17 + id as usize % 811]
        );
    }
    assert_eq!(first.read(&mut session, 1203).1, vec![12; 999]);
    let delete = variable::request(1, 0);
    assert_eq!(session.delete(&delete, 1204), Status::Ok);
    assert_eq!(
        variable::request(1, 0).read(&mut session, 1205).0,
        Status::NotFound
    );
}

#[test]
fn variable_cache_insert_abort_preserves_concurrent_upsert() {
    let dir = TestDirectory::new("cache-insert-abort");
    let store = variable::store(&dir, false, true);
    let mut session = store.start_session();
    for id in 0..600 {
        assert_eq!(
            session.upsert(&mut variable::request(id, 129), id),
            Status::Ok
        );
    }
    let mut read = variable::request(0, 0);
    assert_eq!(session.read(&mut read, 600), Status::Pending);
    let mut update = variable::request(0, 777);
    update.data.fill(15);
    assert_eq!(session.upsert(&mut update, 601), Status::Ok);
    assert!(session.complete_pending(true));
    let old = read.out.borrow_mut().take().unwrap();
    assert_eq!(old, (Status::Ok, vec![88; 129]));
    assert_eq!(
        read.read(&mut session, 602),
        (Status::Ok, vec![15; 777], false)
    );
}

#[test]
fn variable_cache_concurrent_reads_remain_monotonic() {
    let dir = TestDirectory::new("cache-concurrent");
    let store = variable::store(&dir, false, true);
    {
        let mut session = store.start_session();
        for id in 0..600 {
            let mut op = variable::request(id, 128);
            op.data.fill(0);
            assert_eq!(session.upsert(&mut op, id), Status::Ok);
        }
    }
    std::thread::scope(|scope| {
        for worker in 0..4 {
            let store = &store;
            scope.spawn(move || {
                let mut session = store.start_session();
                let mut seen = vec![0; 600];
                for round in 0..3 {
                    for id in 0..600 {
                        let mut op = variable::request(id, 0);
                        if worker < 2 {
                            op.increment = 1;
                            op.suffix = vec![88; 8];
                            let status = session.rmw(&mut op, round * 600 + id);
                            variable::finish_write(&mut session, status);
                        } else {
                            let (status, bytes, _) = op.read(&mut session, round * 600 + id);
                            assert_eq!(status, Status::Ok);
                            let count = u64::from_le_bytes(bytes[..8].try_into().unwrap());
                            assert!(count >= seen[id as usize]);
                            seen[id as usize] = count;
                        }
                    }
                }
            });
        }
    });
    let mut session = store.start_session();
    for id in 0..600 {
        let bytes = variable::request(id, 0).read(&mut session, id).1;
        assert_eq!(u64::from_le_bytes(bytes[..8].try_into().unwrap()), 6);
    }
}
