//! Hash index growth, after FASTER's GrowIndex tests.
use raster::core::LogConfig;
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

fn store(dir: &std::path::Path, buckets: u64) -> FasterKv<u64, AtomicU64> {
    let _ = std::fs::remove_dir_all(dir);
    let device = Arc::new(FileDevice::open(dir, 20, 2).unwrap());
    FasterKv::with_device(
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
            checkpoint_dir: None,
            log: LogConfig {
                page_bits: 12,
                memory_pages: 16,
                mutable_fraction: 0.5,
            },
            ..StoreConfig::default()
        },
        device,
    )
}

fn read(session: &mut Session<'_, u64, AtomicU64>, key: u64) -> (Status, u64) {
    let mut op = Op::new(key, u64::MAX);
    let out = op.out.clone();
    match session.read(&mut op, key) {
        Status::Pending => assert!(session.complete_pending(true)),
        status => ReadContext::on_complete(&mut op, status),
    }
    out.get().expect("read finished")
}

fn rmw(session: &mut Session<'_, u64, AtomicU64>, key: u64, input: u64, serial: u64) {
    match session.rmw(&mut Op::new(key, input), serial) {
        Status::Ok | Status::Pending => {}
        status => panic!("rmw {status:?}"),
    }
}

#[test]
fn growth_keeps_every_key_reachable() {
    let dir = std::env::temp_dir().join(format!("raster-grow-{}", std::process::id()));
    let store = store(&dir, 16);
    const KEYS: u64 = 20_000;
    let mut session = store.start_session();
    for key in 0..KEYS {
        rmw(&mut session, key, key + 1, key);
    }
    assert!(session.complete_pending(true));
    let reported = Arc::new(AtomicU64::new(0));
    for round in 1..=3u64 {
        let r = reported.clone();
        assert!(store.grow_index(Some(Box::new(move |buckets| {
            r.store(buckets, Ordering::SeqCst)
        }))));
        assert!(session.complete_pending(true));
        assert_eq!(reported.load(Ordering::SeqCst), 16 << round);
        for key in 0..KEYS {
            assert_eq!(
                read(&mut session, key),
                (Status::Ok, key + 1),
                "round {round} key {key}"
            );
        }
    }
    drop(session);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn growth_under_concurrent_rmw_loses_no_update() {
    let dir = std::env::temp_dir().join(format!("raster-grow-busy-{}", std::process::id()));
    let store = store(&dir, 64);
    const THREADS: u64 = 4;
    const KEYS: u64 = 4_000;
    const ROUNDS: u64 = 25;
    let grown = AtomicU64::new(0);
    std::thread::scope(|scope| {
        for t in 0..THREADS {
            let store = &store;
            scope.spawn(move || {
                // Another action may already be running; wait for REST.
                let mut session = loop {
                    if let Some(session) = store.try_start_session() {
                        break session;
                    }
                    std::thread::yield_now();
                };
                for round in 0..ROUNDS {
                    for key in 0..KEYS {
                        rmw(&mut session, key, 1, (round * KEYS + key) * THREADS + t);
                    }
                    session.complete_pending(false);
                }
                assert!(session.complete_pending(true));
            });
        }
        while grown.load(Ordering::SeqCst) < 3 {
            std::thread::sleep(std::time::Duration::from_millis(3));
            let g = &grown;
            if store.grow_index(None) {
                let target = g.load(Ordering::SeqCst) + 1;
                while store.system_state().phase != Phase::Rest {
                    std::thread::yield_now();
                }
                g.store(target, Ordering::SeqCst);
            }
        }
    });
    let mut session = store.start_session();
    for key in 0..KEYS {
        assert_eq!(
            read(&mut session, key),
            (Status::Ok, THREADS * ROUNDS),
            "key {key}"
        );
    }
    drop(session);
    drop(store);
    std::fs::remove_dir_all(dir).unwrap();
}

mod common;
use common::varlen::{self as variable, TestDirectory};

#[test]
fn growth_keeps_variable_keys_and_values_reachable() {
    let dir = TestDirectory::new("grow");
    let store = variable::store(&dir, false, true);
    let mut session = store.start_session();
    for id in 0..800 {
        assert_eq!(
            session.upsert(&mut variable::request(id, 17 + id as usize % 811), id),
            Status::Ok
        );
    }
    for id in 0..50 {
        assert_eq!(
            variable::request(id, 0).read(&mut session, 800 + id).0,
            Status::Ok
        );
    }
    for _ in 0..3 {
        assert!(store.grow_index(None));
        assert!(session.complete_pending(true));
    }
    for id in 0..800 {
        let (status, bytes, _) = variable::request(id, 0).read(&mut session, 850 + id);
        assert_eq!(status, Status::Ok);
        assert_eq!(bytes, vec![88; 17 + id as usize % 811]);
    }
}
