mod common;

use common::varlen::{TestDirectory, VarKey, VarRequest, VarValue};
use raster::{
    ColdIndexEntry, ColdStore, ColdStoreConfig, DeleteContext, DeleteOptions, KeyContext,
    LogConfig, ReadContext, RmwContext, RmwOptions, Status, UpsertContext, ValueSlot,
};
use std::cell::Cell;
use std::io;
use std::rc::Rc;
use std::sync::{Arc, Barrier};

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
            out: Rc::new(Cell::new(None)),
        }
    }
}

// SAFETY: fixed-size u64 key.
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

// SAFETY: fixed-size u64 value.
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

// SAFETY: fixed-size u64 value.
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

// SAFETY: fixed-size u64 key.
unsafe impl DeleteContext<u64> for U64Op {
    fn on_complete(&mut self, status: Status) {
        self.out.set(Some((status, 0)));
    }
}

fn finish(
    session: &mut raster::ColdStoreSession<'_, u64, u64>,
    op: &U64Op,
    status: Status,
) -> (Status, u64) {
    if status == Status::Pending {
        assert!(session.complete_pending(true));
        op.out.take().expect("pending completion")
    } else {
        (status, op.value)
    }
}

const SMALL_LOG: LogConfig = LogConfig {
    page_bits: 12,
    memory_pages: 4,
    mutable_fraction: 0.5,
};

fn small_config(buckets: u64) -> ColdStoreConfig {
    ColdStoreConfig {
        index_buckets: buckets,
        index_log: SMALL_LOG,
        data_log: SMALL_LOG,
        ..ColdStoreConfig::default()
    }
}

#[test]
fn evicted_variable_length_keys_with_one_slot_follow_the_data_chain() {
    let directory = TestDirectory::new("cold-store-variable-collisions");
    let store = ColdStore::<VarKey<true>, VarValue>::open(&directory.0, small_config(1)).unwrap();
    let mut session = store.try_start_session().unwrap();
    for key in 0..64 {
        let mut op = VarRequest::<true>::new(key, 173, 391);
        op.data.fill(key as u8);
        let status = session.upsert(&mut op, key + 1);
        assert!(matches!(status, Status::Ok | Status::Pending));
        assert!(session.complete_pending(true));
    }

    let mut op = VarRequest::<true>::new(0, 173, 0);
    assert_eq!(session.read(&mut op, 65), Status::Pending);
    assert!(session.complete_pending(true));
    assert_eq!(op.out.borrow_mut().take(), Some((Status::Ok, vec![0; 391])));

    let mut op = VarRequest::<true>::new(63, 173, 0);
    assert_eq!(session.read(&mut op, 66), Status::Ok);
    ReadContext::on_complete(&mut op, Status::Ok);
    assert_eq!(
        op.out.borrow_mut().take(),
        Some((Status::Ok, vec![63; 391]))
    );
}

#[test]
fn cold_store_rmw_options_delete_conditional_insert_and_multi_gen_recovery() {
    let dir = TestDirectory::new("cold-store-matrix");
    let (tok1, tok2) = {
        let mut store = ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
        {
            let mut s = store.start_session();
            // RMW with create_if_not_exists = false returns NotFound on missing key.
            let mut missing = U64Op::new(10, 5);
            let st = s.rmw_with_options(
                &mut missing,
                1,
                RmwOptions {
                    create_if_not_exists: false,
                },
            );
            assert_eq!(finish(&mut s, &missing, st).0, Status::NotFound);

            // RMW create + accumulate across evicted keys.
            let mut created = U64Op::new(10, 5);
            let st = s.rmw(&mut created, 2);
            assert_eq!(finish(&mut s, &created, st).0, Status::Ok);

            for k in 100..500u64 {
                let mut up = U64Op::new(k, k);
                let st = s.upsert(&mut up, k);
                assert_eq!(finish(&mut s, &up, st).0, Status::Ok);
            }

            // RMW on evicted key 10 adds 7 -> 12.
            let mut add = U64Op::new(10, 7);
            let st = s.rmw(&mut add, 501);
            assert_eq!(finish(&mut s, &add, st).0, Status::Ok);

            // Force tombstone on missing key 999 succeeds, then read sees NotFound.
            let force_del = U64Op::new(999, 0);
            let st = s.delete(
                &force_del,
                502,
                DeleteOptions {
                    force_tombstone: true,
                },
            );
            assert_eq!(finish(&mut s, &force_del, st).0, Status::Ok);

            // Conditional insert with stale Empty snapshot aborts on existing key 10.
            let mut ci = U64Op::new(10, 888);
            let st = s.conditional_insert(&mut ci, ColdIndexEntry::Empty, 503);
            assert_eq!(finish(&mut s, &ci, st).0, Status::Aborted);
        }
        let tok1 = store.checkpoint().unwrap();

        {
            let mut s = store.start_session();
            let mut up = U64Op::new(10, 99);
            let st = s.upsert(&mut up, 600);
            assert_eq!(finish(&mut s, &up, st).0, Status::Ok);
        }
        let tok2 = store.checkpoint().unwrap();
        (tok1, tok2)
    };

    // Recovering latest generation sees key 10 == 99 and key 100 == 100.
    let mut recovered = ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
    recovered.recover(tok2).unwrap();
    let mut s = recovered.start_session();
    let mut r10 = U64Op::new(10, 0);
    let st = s.read(&mut r10, 1);
    assert_eq!(finish(&mut s, &r10, st), (Status::Ok, 99));
    let mut r100 = U64Op::new(100, 0);
    let st = s.read(&mut r100, 2);
    assert_eq!(finish(&mut s, &r100, st), (Status::Ok, 100));
    drop(s);
    drop(recovered);

    // Recovering older generation tok1 sees key 10 == 12.
    let mut older = ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
    older.recover(tok1).unwrap();
    let mut s = older.start_session();
    let mut r10 = U64Op::new(10, 0);
    let st = s.read(&mut r10, 1);
    assert_eq!(finish(&mut s, &r10, st), (Status::Ok, 12));
}

#[test]
fn cold_store_prune_checkpoints_keeps_paired_tokens_and_rejects_corrupt_token() {
    let dir = TestDirectory::new("cold-store-prune");
    let mut store = ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
    let t1 = store.checkpoint().unwrap();
    {
        let mut s = store.start_session();
        let mut op = U64Op::new(1, 11);
        let st = s.upsert(&mut op, 1);
        assert_eq!(finish(&mut s, &op, st).0, Status::Ok);
    }
    let t2 = store.checkpoint().unwrap();
    {
        let mut s = store.start_session();
        let mut op = U64Op::new(2, 22);
        let st = s.upsert(&mut op, 2);
        assert_eq!(finish(&mut s, &op, st).0, Status::Ok);
    }
    let t3 = store.checkpoint().unwrap();

    // Prune everything except t3: removes both data and paired index checkpoints for t1 and t2.
    let pruned = store.prune_checkpoints_except(&[t3]).unwrap();
    assert_eq!(pruned, 4);
    assert!(
        !dir.0
            .join("data/checkpoints/index-checkpoints")
            .join(t1.to_string())
            .exists()
    );
    assert!(
        !dir.0
            .join("data/checkpoints/index-checkpoints")
            .join(t2.to_string())
            .exists()
    );
    assert!(
        dir.0
            .join("data/checkpoints/index-checkpoints")
            .join(t3.to_string())
            .is_dir()
    );

    // Corrupting t3's `cold-index-token` causes prune to fail with InvalidData without deleting anything.
    let tok_file = dir
        .0
        .join("data/checkpoints/index-checkpoints")
        .join(t3.to_string())
        .join("cold-index-token");
    let mut raw = std::fs::read(&tok_file).unwrap();
    raw[10] ^= 0xFF;
    std::fs::write(&tok_file, raw).unwrap();

    let err = store.prune_checkpoints_except(&[t3]).unwrap_err();
    assert_eq!(err.kind(), io::ErrorKind::InvalidData);
    assert!(
        dir.0
            .join("data/checkpoints/index-checkpoints")
            .join(t3.to_string())
            .is_dir()
    );
}

#[test]
fn cold_store_concurrent_rmw_workers_checkpoint_and_reopen() {
    let dir = TestDirectory::new("cold-store-conc-rmw");
    let mut store = ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
    let threads = 4u64;
    let ops_per_thread = 120u64;
    let barrier = Barrier::new(threads as usize);
    let store_ref = Arc::new(store);
    std::thread::scope(|scope| {
        for tid in 0..threads {
            let store = &store_ref;
            let barrier = &barrier;
            scope.spawn(move || {
                let mut s = store.start_session();
                barrier.wait();
                for i in 0..ops_per_thread {
                    let key = i % 16;
                    let mut op = U64Op::new(key, 1);
                    let st = s.rmw(&mut op, tid * 10_000 + i + 1);
                    assert_eq!(finish(&mut s, &op, st).0, Status::Ok);
                }
            });
        }
    });
    store = Arc::try_unwrap(store_ref).ok().expect("unique cold store");
    let token = store.checkpoint().unwrap();
    drop(store);

    let mut reopened = ColdStore::<u64, u64>::open(&dir.0, small_config(64)).unwrap();
    reopened.recover(token).unwrap();
    let mut s = reopened.start_session();
    let mut total = 0u64;
    for key in 0..16u64 {
        let mut r = U64Op::new(key, 0);
        let st = s.read(&mut r, key + 1);
        let (status, val) = finish(&mut s, &r, st);
        assert_eq!(status, Status::Ok);
        total += val;
    }
    assert_eq!(total, threads * ops_per_thread);
}
